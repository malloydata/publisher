// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one traversal engine over a compiled query and the sources it reads,
 * for both string walks: what an entry point's gates and row scope read
 * (`gate_reads.ts`), and which strings a query's result orders, groups or
 * compares by (`result_reads.ts`). One {@link ReadWalk} carries one
 * traversal's state (its step budget, what it has handled once, whether a
 * read could not be followed) and its one way of reading the IR: a source's
 * fields, a stage's outputs, a query-shaped source's base and stages, and
 * whether the answer reads a source's own table. Each entry point drives it
 * for the facts it returns.
 *
 * A walk's {@link WalkPolicy} holds what differs by entry point: how
 * malformed IR is read, the step budget, and whether an extension of a
 * stored query-shaped source counts as stored when the compile names no
 * source with its query. Both walks read every condition by one rule
 * (`string_uses.ts`).
 */

import { exprHasDoubleLiteral } from "../domain/number_given_literal";
import {
   activeName,
   fieldAt,
   fieldsByName,
   isAggregateExpression,
} from "../../model/ir/fields";

import { fieldPathsIn } from "./gate_paths";
import type { ColumnOrigin } from "./gate_reads_types";
import {
   conditionUse,
   equalityOnlyExpr,
   NON_STRING_OPERATORS,
   nonStringType,
} from "./string_uses";
import {
   type IdMembership,
   queryKey,
   querySourceIDs,
   storedUpstreamResolver,
} from "./stored_upstream";

/**
 * What differs between the walks that drive the engine. Each value keeps the
 * behaviour its walk had before the two were one engine.
 */
export interface WalkPolicy {
   /**
    * Malformed IR fails the walk: a `fields` (or a stage's `queryFields`)
    * that is there but not a list throws, for a caller that fails closed on
    * a throw. Otherwise it reads as no fields.
    */
   readonly strict: boolean;
   /** The steps a walk takes before it stops, unresolved. */
   readonly maxSteps: number;
   /**
    * An extension of a stored query-shaped source, however many extends
    * deep, is stored too, found through `extends` when the compile names no
    * source carrying its query (an import of an import).
    */
   readonly storedThroughExtends: boolean;
}

/** The gate walk's policy (`gate_reads.ts`). */
export const GATE_POLICY: WalkPolicy = {
   strict: true,
   maxSteps: 4096,
   storedThroughExtends: true,
};

/** The result walk's policy (`result_reads.ts`). */
export const RESULT_POLICY: WalkPolicy = {
   strict: false,
   maxSteps: 8192,
   storedThroughExtends: false,
};

/** Scalar types whose equality no collation decides. */
const BYTE_EXACT_TYPES = new Set([
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
]);

interface FieldLike {
   name?: unknown;
   as?: unknown;
   e?: unknown;
   join?: unknown;
   type?: unknown;
   path?: unknown;
   fields?: unknown;
   pipeline?: unknown;
   expressionType?: unknown;
   onExpression?: unknown;
   primaryKey?: unknown;
   sourceID?: unknown;
   query?: unknown;
}

/** One stage of a compiled query, as the walk reads it. */
interface Stage {
   type?: unknown;
   indexFields?: unknown;
   queryFields?: unknown;
   filterList?: unknown;
   orderBy?: unknown;
   limit?: unknown;
   isRepeated?: unknown;
   outputStruct?: unknown;
}

/** A query-shaped source's query, as the walk reads it. */
interface QueryLike {
   structRef?: unknown;
   pipeline?: unknown;
}

/** What the query-filter walk carries through one query. */
interface FilterContext {
   readonly entry: unknown;
   readonly pipeline: readonly Stage[];
   readonly namedMeasures: boolean;
   /** The named measures already followed, by path. */
   readonly followed: Set<string>;
   /**
    * The first stage applied to stored rows, and what the stage before it
    * outputs (the entry point when 0): a stage before it was computed by
    * the build, so its outputs are stored columns, read by their type.
    */
   readonly fromStage: number;
   readonly base: unknown;
}

/** The path `e` names when it is only a field reference, else undefined. */
export function bareFieldPath(e: unknown): string[] | undefined {
   const n = e as { node?: unknown; path?: unknown } | undefined;
   return n?.node === "field" &&
      Array.isArray(n.path) &&
      n.path.length > 0 &&
      n.path.every((p) => typeof p === "string")
      ? (n.path as string[])
      : undefined;
}

/** Whether an expression type is a window function's. */
function isAnalytic(t: unknown): boolean {
   return typeof t === "string" && t.includes("analytic");
}

/** The input of a stage after the first: an earlier stage's output. */
const LATER_STAGE = Symbol("later stage");

function asArray(x: unknown): unknown[] {
   return Array.isArray(x) ? x : [];
}

/**
 * The terms of every filtered expression (`count() { where: … }`) in `e`,
 * at any depth.
 */
function filteredTerms(e: unknown, out: unknown[] = [], depth = 0): unknown[] {
   if (depth > 64 || e === null || typeof e !== "object") return out;
   if (Array.isArray(e)) {
      for (const x of e) filteredTerms(x, out, depth + 1);
      return out;
   }
   const n = e as { node?: unknown; kids?: { filterList?: unknown } };
   if (n.node === "filteredExpr") {
      for (const f of asArray(n.kids?.filterList)) {
         out.push((f as { e?: unknown }).e);
      }
   }
   for (const v of Object.values(e)) filteredTerms(v, out, depth + 1);
   return out;
}

/**
 * `e` with each field reference (`node: "field"`) replaced by what `to`
 * returns for its path, or undefined when `to` returns undefined for any.
 */
function withFields(
   e: unknown,
   to: (path: string[]) => unknown,
   depth = 0,
): unknown {
   if (depth > 64) return undefined;
   if (e === null || typeof e !== "object") return e;
   if (Array.isArray(e)) {
      const out = e.map((x) => withFields(x, to, depth + 1));
      return out.some((x, i) => x === undefined && e[i] !== undefined)
         ? undefined
         : out;
   }
   const n = e as { node?: unknown; path?: unknown };
   if (n.node === "field" && Array.isArray(n.path)) {
      return to(n.path as string[]);
   }
   const out: Record<string, unknown> = {};
   for (const [k, v] of Object.entries(e)) {
      const w = withFields(v, to, depth + 1);
      if (w === undefined && v !== undefined) return undefined;
      out[k] = w;
   }
   return out;
}

/**
 * The warehouse column a plain field named `column` of `source` reads, when
 * `source` is a `.table()` source; undefined for any other relation (a
 * query stage, author SQL), whose column the build computed.
 */
function tableColumnOf(
   source: unknown,
   column: string,
): ColumnOrigin | undefined {
   const s = source as
      | { type?: unknown; tablePath?: unknown; connection?: unknown }
      | undefined;
   return s?.type === "table" &&
      typeof s.tablePath === "string" &&
      typeof s.connection === "string"
      ? { connectionName: s.connection, table: s.tablePath, column }
      : undefined;
}

/** One stage's output field still to follow back, and the names it went by. */
interface Wanted {
   path: string[];
   chain: string[];
}

/** How a value is used by the result. */
type Use = "order" | "group" | "value";

/**
 * Whether a walk judges what an expression does (it is computed when the
 * stored table is read), or only traces which columns a value comes from
 * (it was computed before: a stored stage, or a stage judged on its own).
 */
type Mode = "judge" | "trace";

/** Where a field path is read: a source's fields, or a stage's outputs. */
type Scope =
   | {
        readonly kind: "source";
        readonly source: unknown;
        /** The join path from the entry point (or the inner base) to `source`. */
        readonly prefix: readonly string[];
        /** The path is read from the query's entry point. */
        readonly entry: boolean;
     }
   | {
        readonly kind: "stage";
        readonly stage: Stage;
        /** What the stage reads. */
        readonly input: Scope;
     };

const RANGE_OPERATORS = new Set([">", "<", ">=", "<="]);
const EQUALITY_OPERATORS = new Set(["=", "!=", "like", "!like"]);
/**
 * Functions whose value is chosen by ordering their arguments: a scalar
 * `greatest`/`least`, and a window's `min`/`max` over its frame.
 */
const ORDERING_FUNCTIONS = new Set([
   "greatest",
   "least",
   "min",
   "max",
   "min_window",
   "max_window",
   "min_cumulative",
   "max_cumulative",
]);
/**
 * Functions that compare their string arguments for equality, or search one
 * in another, which a nondeterministic collation does otherwise.
 */
const EQUALITY_FUNCTIONS = new Set([
   "nullif",
   "starts_with",
   "ends_with",
   "strpos",
   "replace",
   "split_part",
   "regexp_extract",
   "regexp_replace",
]);
/**
 * Functions whose value (a number) does not depend on how a collation
 * compares their string argument: its length, its first code point.
 */
const COLLATION_FREE_FUNCTIONS = new Set([
   "length",
   "byte_length",
   "ascii",
   "unicode",
]);
/** Aggregate functions known not to order their argument. */
const UNORDERED_AGGREGATES = new Set([
   "string_agg",
   "count",
   "sum",
   "avg",
   "stddev",
   "variance",
]);

/**
 * Whether a cast makes a string: a cast to a string, or a raw cast to a
 * type that may be one.
 */
function castMakesString(n: Record<string, unknown>): boolean {
   const dst = (n.dstType as { type?: unknown } | undefined)?.type;
   if (dst !== undefined) return dst === "string";
   return !/^\s*(big|small|tiny)?(int|integer|numeric|decimal|real|double|float|bool|boolean|date|time|timestamp|timestamptz)\b/i.test(
      String(n.dstSQLType ?? ""),
   );
}

/** A string column a value takes its collation from, and whether its path is the entry point's. */
interface Col {
   readonly path: readonly string[];
   readonly entry: boolean;
   /**
    * Every name the value goes by on the way from the column to the read (the
    * column's, a rename's, a dimension's, a stage output's), any of which a
    * stored table may hold it under.
    */
   readonly names: readonly string[];
   /**
    * The names the column goes by where the walk reached its source (its
    * own, and the name a query reads it by there): the ones a stored table
    * holding it may hold it under. A name given to the value downstream (a
    * dimension's, a stage output's) is in {@link names} only.
    */
   readonly held: readonly string[];
   /**
    * The column's source is known to be read live, never from a stored
    * table ({@link ReadWalk.knownLive}).
    */
   readonly live: boolean;
   /**
    * The stored upstream, by sourceID, whose table holds the column, or
    * undefined when it reaches none ({@link storedUpstreamResolver}).
    */
   readonly upstream: string | undefined;
   /** An expression computes the value from the column (`upper(c)`, `concat`). */
   readonly derived?: true;
}

/**
 * Where a value's collation comes from, as Postgres derives it
 * (`assign_collations_walker`): one or more string columns (implicit), the
 * database's default (a literal, a given, a string made from no string), or
 * nothing (not a string).
 */
type Src =
   | { readonly kind: "none" }
   | { readonly kind: "default" }
   | { readonly kind: "columns"; readonly cols: ReadonlyMap<string, Col> };

const NONE: Src = { kind: "none" };
const DEFAULT: Src = { kind: "default" };

/**
 * The collation of a value made from `srcs` together (a `concat`, a `pick`'s
 * values, a comparison's operands): a column's outranks the default, and
 * the default outranks nothing.
 */
function combine(srcs: readonly Src[]): Src {
   const cols = new Map<string, Col>();
   let dflt = false;
   for (const s of srcs) {
      if (s.kind === "columns") for (const [k, c] of s.cols) cols.set(k, c);
      else if (s.kind === "default") dflt = true;
   }
   if (cols.size > 0) return { kind: "columns", cols };
   return dflt ? DEFAULT : NONE;
}

/**
 * The column `path` (read from the entry point or not), as a {@link Src}:
 * held by its own name (`name`) and the name the path reads it by.
 */
function column(
   path: readonly string[],
   entry: boolean,
   live: boolean,
   upstream: string | undefined,
   name: unknown,
): Src {
   const read = path[path.length - 1];
   const names =
      typeof name === "string" && name !== read ? [read, name] : [read];
   return {
      kind: "columns",
      cols: new Map([
         [
            `${entry ? "e" : "x"}\u0000${path.join("\u0000")}`,
            { path, entry, names, held: names, live, upstream },
         ],
      ]),
   };
}

/** `src` as a value an expression computed from its columns. */
function derived(src: Src): Src {
   if (src.kind !== "columns") return src;
   const cols = new Map<string, Col>();
   for (const [k, c] of src.cols) cols.set(k, { ...c, derived: true });
   return { kind: "columns", cols };
}

/** `src` with `name` among the names each of its columns goes by. */
function alias(src: Src, name: unknown): Src {
   if (src.kind !== "columns" || typeof name !== "string") return src;
   const cols = new Map<string, Col>();
   for (const [k, c] of src.cols) {
      cols.set(
         k,
         c.names.includes(name) ? c : { ...c, names: [...c.names, name] },
      );
   }
   return { kind: "columns", cols };
}

/** Nodes whose value is not a string, whatever their operands are. */
const NON_STRING_NODES = new Set([
   "and",
   "or",
   "not",
   "is-null",
   "is-not-null",
   "+",
   "-",
   "*",
   "/",
   "%",
   "unary-",
   "trunc",
   "extract",
   "delta",
   "timeDiff",
]);

/** A path's records, by its key, and whether each is read from the entry point. */
export class Reads {
   readonly paths = new Map<string, readonly string[]>();
   /** Each entry path's names, by its key. */
   readonly names = new Map<string, Set<string>>();
   /** Each entry path's held names ({@link Col.held}), by its key. */
   readonly held = new Map<string, Set<string>>();
   /** The keys of entry paths every read of which is of a known-live source. */
   readonly live = new Map<string, boolean>();
   /**
    * Each entry path's stored upstream, by its key: undefined when any read
    * of it reaches none, or two reads reach different ones.
    */
   readonly upstreams = new Map<string, string | undefined>();
   /** A read that is not a path from the entry point (an inner query's base). */
   elsewhere = false;
   /**
    * Those reads' columns, by key: the names each goes by and its stored
    * upstream, as for an entry path's.
    */
   readonly elsewhereColumns = new Map<
      string,
      {
         names: Set<string>;
         held: Set<string>;
         upstream: string | undefined;
         /** Every read is of the owner's own column, uncomputed and not through a join. */
         plain: boolean;
      }
   >();
   /** A string under the database's default collation was compared. */
   literal = false;
   /** The columns one value combines, which must hold one collation. */
   readonly same: (readonly string[])[][] = [];

   consume(src: Src): void {
      if (src.kind === "default") {
         this.literal = true;
         return;
      }
      if (src.kind !== "columns") return;
      const group: (readonly string[])[] = [];
      for (const [k, c] of src.cols) {
         if (!c.entry) {
            this.elsewhere = true;
            const seen = this.elsewhereColumns.get(k);
            const plain = c.derived !== true && c.path.length === 1;
            if (seen === undefined) {
               this.elsewhereColumns.set(k, {
                  names: new Set(c.names),
                  held: new Set(c.held),
                  upstream: c.upstream,
                  plain,
               });
            } else {
               for (const n of c.names) seen.names.add(n);
               for (const n of c.held) seen.held.add(n);
               if (seen.upstream !== c.upstream) seen.upstream = undefined;
               seen.plain &&= plain;
            }
         } else {
            const key = c.path.join("\u0000");
            this.paths.set(key, c.path);
            let names = this.names.get(key);
            if (names === undefined) {
               names = new Set();
               this.names.set(key, names);
            }
            for (const n of c.names) names.add(n);
            let held = this.held.get(key);
            if (held === undefined) {
               held = new Set();
               this.held.set(key, held);
            }
            for (const n of c.held) held.add(n);
            this.live.set(key, (this.live.get(key) ?? true) && c.live);
            const seen = this.upstreams.has(key);
            this.upstreams.set(
               key,
               !seen || this.upstreams.get(key) === c.upstream
                  ? c.upstream
                  : undefined,
            );
            group.push(c.path);
         }
      }
      if (src.cols.size > 1) this.same.push(group);
   }

   get empty(): boolean {
      return this.paths.size === 0 && !this.elsewhere && !this.literal;
   }
}

/**
 * The field references in `e` (`field`, a stage's `outputField`), each as
 * its own node, at any depth.
 */
function fieldLeaves(e: unknown, out: unknown[] = [], depth = 0): unknown[] {
   if (depth > 64 || e === null || typeof e !== "object") return out;
   if (Array.isArray(e)) {
      for (const x of e) fieldLeaves(x, out, depth + 1);
      return out;
   }
   const n = (e as { node?: unknown }).node;
   if (n === "field" || n === "outputField") {
      out.push(e);
      return out;
   }
   // A function's per-dialect templates are not its operands.
   for (const [k, v] of Object.entries(e)) {
      if (k !== "overload" && k !== "at") fieldLeaves(v, out, depth + 1);
   }
   return out;
}

/**
 * The traversal engine ({@link WalkPolicy} for what differs by walk). The
 * gate facts are recorded in the order the walk reaches them, so the
 * positional arrays (`columns`, `columnOrigins`, `columnUpstreams`,
 * `columnHeld`) stay index-aligned; the result facts are kept by path.
 */
export class ReadWalk {
   // The gate facts (`GateReads`, `gate_reads.ts`).
   readonly names = new Set<string>();
   readonly columns: string[][] = [];
   /** Each of {@link columns}'s origin, by position (GateReads.columnOrigins). */
   readonly columnOrigins: (ColumnOrigin | undefined)[] = [];
   /** Each of {@link columns}'s stored upstream, by position (GateReads.columnUpstreams). */
   readonly columnUpstreams: (string | undefined)[] = [];
   /** Each of {@link columns}'s held names, by position (GateReads.columnHeld). */
   readonly columnHeld: string[][] = [];
   scoped = false;
   /** A `where:` term holds a number literal not every engine reads exactly. */
   doubleLiteral = false;
   equalityOnly = true;
   comparesNoString = true;
   /**
    * Every string comparison read so far compares a plain column against
    * values that take no collation of their own (`GateReads.comparesOnlyColumns`).
    */
   comparesOnlyColumns = true;
   readonly entryPaths: string[][] = [];
   /** Of {@link entryPaths}, those that read a byte-exact column (GateReads.byteExactEntryPaths). */
   readonly byteExactEntryPaths: string[][] = [];
   entryPathsComplete = true;

   // The result facts (`ResultReads`, `result_reads.ts`).
   readonly ordered = new Reads();
   readonly grouped = new Reads();

   /** A read could not be followed: the caller fails closed. */
   unresolved = false;
   private steps = 0;
   /** Each join handled once, by the join field itself. */
   private readonly joined = new Set<unknown>();
   /**
    * Each query-shaped source whose own query was judged, kept apart from
    * {@link joined}: a joined query-shaped source is both, and its own
    * stages are judged when it is reached through the join.
    */
   private readonly innerJudged = new Set<unknown>();
   /**
    * The stages of the query a stored result already holds (before
    * `fromStage`, and `orderOnly`): their outputs are columns of its table,
    * computed by its build, so a condition reads them by their own type.
    */
   private readonly storedStages = new Set<unknown>();
   /** The stored upstream a column's owner is read from. */
   private readonly upstreamOf: (owner: unknown) => string | undefined;

   constructor(
      private readonly modelDef: unknown,
      private readonly policy: WalkPolicy,
      /** The sources whose tables the answer reads, by `sourceID`. */
      private readonly stored: IdMembership,
      options: {
         /**
          * The sources the answer's compile re-rooted on their stored tables,
          * by `sourceID`, read or not ({@link scopeJoins}).
          */
         rerooted?: IdMembership;
         /** Every source whose table the answer reads ({@link knownLive}). */
         storedSources?: ReadonlySet<string>;
         /** More sources a column's upstream may resolve to (`resultReadsOfQuery`). */
         upstreams?: ReadonlySet<string>;
      } = {},
   ) {
      this.rerooted = options.rerooted ?? new Set();
      this.storedSources = options.storedSources ?? new Set();
      const upstreams = options.upstreams;
      this.upstreamOf = storedUpstreamResolver(
         modelDef,
         upstreams === undefined
            ? stored
            : { has: (id) => stored.has(id) || upstreams.has(id) },
      );
   }

   private readonly rerooted: IdMembership;
   private readonly storedSources: ReadonlySet<string>;

   private tooDeep(): boolean {
      return ++this.steps > this.policy.maxSteps;
   }

   /** A source's fields, by the name each goes by. */
   private fieldsOf(source: unknown): Map<string, FieldLike> {
      return fieldsByName<FieldLike>(source, this.policy.strict);
   }

   /** The field a path names on `source`, through joins. */
   private fieldOn(
      source: unknown,
      path: readonly string[],
   ): FieldLike | undefined {
      return fieldAt<FieldLike>(source, path, this.policy.strict);
   }

   /** The type of the field a path names on `source`, through joins. */
   typeAt(source: unknown, path: readonly string[]): unknown {
      return this.fieldOn(source, path)?.type;
   }

   /** The fields one stage outputs, by the name each goes by. */
   private stageFields(stage: Stage): Map<string, FieldLike> {
      const byName = new Map<string, FieldLike>();
      // Strict: a list that is not one fails, as for a source's fields.
      const list = (
         this.policy.strict
            ? (stage.queryFields ?? [])
            : asArray(stage.queryFields)
      ) as FieldLike[];
      for (const qf of list) {
         if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            const p = qf.path as string[];
            byName.set(p[p.length - 1], qf);
         } else if (qf.name !== undefined) {
            byName.set(activeName(qf), qf);
         }
      }
      return byName;
   }

   /** The source a query-shaped source's query runs on, or undefined. */
   private baseOf(query: QueryLike): unknown {
      const ref = query.structRef;
      const base =
         typeof ref === "string"
            ? (
                 this.modelDef as
                    | { contents?: Record<string, unknown> }
                    | undefined
              )?.contents?.[ref]
            : ref;
      return base === null ? undefined : base;
   }

   /**
    * Whether the answer reads `source`'s own table: its `sourceID` is
    * stored, or it carries a stored query-shaped source's query unchanged
    * (`p_plain extend { where: … }`), whose stage outputs are then that
    * table's columns as well, so its stages were computed by the build.
    * Under {@link WalkPolicy.storedThroughExtends}, an extension found
    * through `extends` is too.
    */
   private isStored(source: unknown): boolean {
      const s = source as { sourceID?: unknown; query?: unknown } | undefined;
      if (typeof s?.sourceID === "string" && this.stored.has(s.sourceID)) {
         return true;
      }
      if (s?.query === undefined) return false;
      const query = queryKey(s.query);
      if (
         (querySourceIDs(this.modelDef).get(query) ?? []).some((id) =>
            this.stored.has(id),
         )
      ) {
         return true;
      }
      // An extension of a stored query-shaped source, however many extends
      // deep, carries its query: the only way to know it when this compile
      // holds no definition of that source by name (an import of an import).
      return (
         this.policy.storedThroughExtends && this.upstreamOf(s) !== undefined
      );
   }

   // The gate walk.

   /**
    * Record `path`, read from the entry point, as a compared path; `own` is
    * the same path from `source`, the source it names a field of. One that
    * reads a column no collation compares ({@link byteExactKey}) is recorded
    * as such too: a stored query-shaped source's boolean stage output is a
    * column of its table, not a value computed from strings at read.
    */
   recordEntryPath(
      path: readonly string[],
      source: unknown,
      own: readonly string[] = path,
   ): void {
      this.entryPaths.push([...path]);
      if (this.byteExactKey(source, own)) {
         this.byteExactEntryPaths.push([...path]);
      }
   }

   /** A string comparison not known to compare only columns. */
   private noColumnsOnly(): void {
      this.comparesNoString = false;
      this.comparesOnlyColumns = false;
   }

   /**
    * Whether every comparison in `e` (a query's own filter term on
    * `owner`'s fields) compares under a column's collation, as Postgres
    * derives it: a plain string column (no expression, not a stage output)
    * against string literals or givens, whose collation the column's
    * outranks, or values that are not strings at all, under `and`, `or`,
    * `not`. Two columns, a function, a computed field or any other node
    * reads false, and the comparison is judged under the default too.
    */
   private onlyColumnComparisons(
      e: unknown,
      owner: unknown,
      depth = 0,
   ): boolean {
      if (depth > 64 || e === null || typeof e !== "object") return false;
      const n = e as {
         node?: unknown;
         e?: unknown;
         kids?: {
            left?: unknown;
            right?: unknown;
            e?: unknown;
            oneOf?: unknown;
         };
      };
      const rec = (x: unknown) =>
         this.onlyColumnComparisons(x, owner, depth + 1);
      const coercible = (x: unknown) => {
         const k = (x as { node?: unknown } | null)?.node;
         return k === "stringLiteral" || k === "given" || k === "null";
      };
      const notString = (x: unknown) => {
         const k = (x as { node?: unknown; path?: unknown } | null)?.node;
         if (k === "field") {
            const t = this.typeAt(
               owner,
               asArray((x as { path?: unknown }).path) as string[],
            );
            return nonStringType(t);
         }
         return (
            k === "numberLiteral" ||
            k === "true" ||
            k === "false" ||
            k === "null" ||
            k === "dateLiteral" ||
            k === "timestampLiteral"
         );
      };
      const column = (x: unknown) => this.plainStringColumn(x, owner);
      switch (n.node) {
         case "and":
         case "or":
            return rec(n.kids?.left) && rec(n.kids?.right);
         case "not":
         case "()":
            return rec(n.e);
         case "is-null":
         case "is-not-null":
            return true;
         case "=":
         case "!=":
         case ">":
         case "<":
         case ">=":
         case "<=":
         case "like":
         case "!like": {
            const { left, right } = n.kids ?? {};
            if (notString(left) && notString(right)) return true;
            return (
               (column(left) && coercible(right)) ||
               (coercible(left) && column(right))
            );
         }
         case "in": {
            const oneOf = n.kids?.oneOf;
            return (
               column(n.kids?.e) &&
               Array.isArray(oneOf) &&
               oneOf.every(coercible)
            );
         }
         default:
            return false;
      }
   }

   /** Whether `x` reads a stored string column as it is, on `owner`. */
   private plainStringColumn(x: unknown, owner: unknown): boolean {
      const f = x as { node?: unknown; path?: unknown } | null;
      if (
         f?.node !== "field" ||
         !Array.isArray(f.path) ||
         f.path.length === 0
      ) {
         return false;
      }
      let at: unknown = owner;
      let field: FieldLike | undefined;
      for (const name of f.path as string[]) {
         // A query-shaped source's field is a stage output, computed.
         if ((at as { query?: unknown } | undefined)?.query !== undefined) {
            return false;
         }
         field = this.fieldsOf(at).get(name);
         if (field === undefined) return false;
         at = field;
      }
      return (
         field?.type === "string" &&
         field.e === undefined &&
         field.join === undefined
      );
   }

   /** A given's declared type, by its id in the model, or undefined. */
   givenType(id: unknown): string | undefined {
      const g = (
         this.modelDef as {
            givens?: Record<string, { type?: { type?: unknown } }>;
         }
      )?.givens?.[String(id)];
      const t = g?.type?.type;
      return typeof t === "string" ? t : undefined;
   }

   /** The declared types of the givens named `name`, every one. */
   givenTypesNamed(name: string): (string | undefined)[] {
      const givens = (
         this.modelDef as {
            givens?: Record<
               string,
               { name?: unknown; type?: { type?: unknown } }
            >;
         }
      )?.givens;
      return Object.values(givens ?? {})
         .filter((g) => g.name === name)
         .map((g) =>
            typeof g.type?.type === "string" ? g.type.type : undefined,
         );
   }

   /**
    * Whether every leaf of `e` is a non-string value (`GateReads`'s
    * `comparesNoString`), its fields typed on `source`.
    */
   leavesNotString(
      e: unknown,
      source: unknown,
      depth = 0,
      /** Judge the joins a field is read through ({@link joinsCompareNoString}). */
      throughJoins = true,
   ): boolean {
      if (depth > 64 || e === null || typeof e !== "object") return false;
      const n = e as { node?: unknown; path?: unknown; id?: unknown };
      switch (n.node) {
         case "field":
            return (
               Array.isArray(n.path) &&
               nonStringType(this.typeAt(source, n.path as string[])) &&
               (!throughJoins ||
                  this.joinsCompareNoString(source, n.path as string[]))
            );
         case "given":
            return nonStringType(this.givenType(n.id));
         case "numberLiteral":
         case "true":
         case "false":
         case "null":
         case "dateLiteral":
         case "timestampLiteral":
         case "timestamptzLiteral":
         case "now":
            return true;
         case "case":
            return this.pickLeavesNotString(e, source, depth, throughJoins);
         case "is-null":
         case "is-not-null":
            // A null test of a field compares no value: a stored copy holds
            // its nulls where live does, under any collation, as long as
            // the joins it is read through match rows comparing no string.
            // Of anything else (`nullif(name, 'x') is null`), its operand is
            // judged. A computed field is judged where it is followed.
            {
               const path = bareFieldPath((e as { e?: unknown }).e);
               if (
                  path !== undefined &&
                  (!throughJoins || this.joinsCompareNoString(source, path))
               ) {
                  return true;
               }
            }
            break;
         default:
            if (
               typeof n.node !== "string" ||
               !NON_STRING_OPERATORS.has(n.node)
            ) {
               return false;
            }
      }
      for (const [k, v] of Object.entries(e)) {
         if (k === "node" || k === "at" || k === "typeDef") continue;
         if (v === null || typeof v !== "object") continue;
         const kids = Array.isArray(v) ? v : [v];
         for (const kid of kids) {
            // `kids: { left, right }` holds the operands one level down.
            const operands =
               kid !== null &&
               typeof kid === "object" &&
               !("node" in (kid as object))
                  ? Object.values(kid as object)
                  : [kid];
            for (const o of operands) {
               if (!this.leavesNotString(o, source, depth + 1, throughJoins)) {
                  return false;
               }
            }
         }
      }
      return true;
   }

   /**
    * Whether a `pick` (`node: "case"`) has only non-string leaves: it
    * compares only what its conditions (and a `pick … when` value) compare,
    * and yields only what its branches yield, so `pick 1 when amt > 1 else
    * 0` compares no string, while a condition or a branch holding one
    * (`pick 1 when category > 'M' else 0`, `pick 'a' when … else 'b'`) does.
    * A shape other than one or more conditions, each with its branch, and
    * an optional value and `else`, reads false.
    */
   private pickLeavesNotString(
      e: unknown,
      source: unknown,
      depth: number,
      throughJoins: boolean,
   ): boolean {
      const kids = (e as { kids?: unknown }).kids;
      if (kids === null || typeof kids !== "object") return false;
      const { caseValue, caseWhen, caseThen, caseElse, ...rest } = kids as {
         caseValue?: unknown;
         caseWhen?: unknown;
         caseThen?: unknown;
         caseElse?: unknown;
      };
      if (
         Object.keys(rest).length > 0 ||
         !Array.isArray(caseWhen) ||
         !Array.isArray(caseThen) ||
         caseWhen.length === 0 ||
         caseWhen.length !== caseThen.length
      ) {
         return false;
      }
      return [caseValue, ...caseWhen, ...caseThen, caseElse]
         .filter((x) => x !== undefined)
         .every((x) =>
            this.leavesNotString(x, source, depth + 1, throughJoins),
         );
   }

   /**
    * Whether each join `path` is read through (all but its last name)
    * matches its rows comparing no string: whether a joined row is there at
    * all, so whether its fields are null, follows its `on:`, which a
    * collation decides when it compares strings (`on: cat = tt.category`).
    * Its `on:` is read on the source that declares the join, its leaves by
    * type alone.
    */
   joinsCompareNoString(source: unknown, path: readonly string[]): boolean {
      let at = source;
      for (const name of path.slice(0, -1)) {
         const f = this.fieldsOf(at).get(name);
         if (f === undefined) return false;
         if (f.join !== undefined) {
            const on = (f as { onExpression?: unknown }).onExpression;
            if (on !== undefined && !this.leavesNotString(on, at, 0, false)) {
               return false;
            }
         }
         at = f;
      }
      return true;
   }

   /**
    * Whether `e` keeps `GateReads`'s `equalityOnly`: an equality, or a
    * comparison whose every leaf is a non-string value, which no collation
    * orders (`amount > 100`).
    */
   private equalityOrNotString(e: unknown, source: unknown): boolean {
      return (
         conditionUse(e, (x) => this.leavesNotString(x, source)) !== "order"
      );
   }

   /**
    * Follow a field path of `source` to the columns it reads. `entry`: the
    * path, behind `joins`, is read from the entry point, so a computed
    * field's reads are entry paths too.
    */
   resolve(
      source: unknown,
      path: readonly string[],
      chain: readonly string[],
      joins: readonly string[] = [],
      entry = false,
   ): void {
      if (this.tooDeep() || path.length === 0) {
         this.unresolved = true;
         return;
      }
      const f = this.fieldsOf(source).get(path[0]);
      this.names.add(path[0]);
      if (f === undefined) {
         this.unresolved = true;
         return;
      }
      // A field computed with a number literal not every engine reads
      // exactly (`r01 is rnum - 0.1`): a gate or scope that reads it,
      // however far down, compares as that literal is read.
      if (exprHasDoubleLiteral((f as { e?: unknown }).e)) {
         this.doubleLiteral = true;
      }
      if (path.length > 1) {
         if (f.join === undefined) {
            this.unresolved = true;
            return;
         }
         this.joinKeys(source, f, chain, joins, entry);
         // A stored table holds a joined source's fields under the join's
         // name: an inlined join's record, or flattened as `<join>__<field>`.
         this.resolve(
            f,
            path.slice(1),
            [...chain, path[0]],
            [...joins, path[0]],
            entry,
         );
         return;
      }
      this.followField(source, f, chain, joins, entry);
   }

   /**
    * A join read through decides which rows are there (and so which of its
    * fields are null) by its `on:`. One that compares strings matches rows
    * under their collation, so its key fields are compared as the read is:
    * each is a path a probe judges, its column one the read holds. Under a
    * deterministic collation equality is byte equality, as a stored copy
    * compares it; a nondeterministic one (case-insensitive ICU) is judged
    * unknown, and refuses.
    */
   private joinKeys(
      source: unknown,
      join: FieldLike,
      chain: readonly string[],
      joins: readonly string[],
      entry: boolean,
   ): void {
      if (this.joined.has(join)) return;
      this.joined.add(join);
      const on = (join as { onExpression?: unknown }).onExpression;
      if (exprHasDoubleLiteral(on)) this.doubleLiteral = true;
      if (on === undefined || this.leavesNotString(on, source, 0, false)) {
         return;
      }
      if (!this.equalityOrNotString(on, source)) this.equalityOnly = false;
      for (const p of fieldPathsIn(on)) {
         // A key no collation compares (a number column, or a stored
         // source's number stage output) matches byte for byte, live and
         // stored alike: it has no collation to judge.
         if (!this.byteExactKey(source, p)) {
            if (entry) this.entryPaths.push([...joins, ...p]);
            else this.entryPathsComplete = false;
         }
         this.resolve(source, p, chain, joins, entry);
      }
   }

   /**
    * Whether the join key `path` of `source` is a column whose equality is
    * byte-exact: a field of a non-string scalar type with no expression,
    * whose owner is table-backed or has its own table stored. A stage
    * output computed when the table is read may be computed from strings
    * no path names, so it is not.
    */
   private byteExactKey(source: unknown, path: readonly string[]): boolean {
      let owner = source;
      let f: FieldLike | undefined;
      for (const [i, name] of path.entries()) {
         f = this.fieldsOf(owner).get(name);
         if (f === undefined) return false;
         if (i < path.length - 1) owner = f;
      }
      if (f === undefined || f.e !== undefined || f.join !== undefined) {
         return false;
      }
      if (!BYTE_EXACT_TYPES.has(String(f.type))) return false;
      return (
         (owner as { query?: unknown } | undefined)?.query === undefined ||
         this.isStored(owner)
      );
   }

   /** Follow one field: a rename, an expression, a stage output or a column. */
   private followField(
      source: unknown,
      f: FieldLike,
      chain: readonly string[],
      joins: readonly string[],
      entry: boolean,
   ): void {
      const name = activeName(f);
      const stored = typeof f.name === "string" ? f.name : name;
      this.names.add(name);
      this.names.add(stored);
      const along = [...chain, name, stored];
      if (f.e !== undefined) {
         if (!this.equalityOrNotString(f.e, source)) this.equalityOnly = false;
         // A computed field's own comparison is the gate's too: a boolean
         // over a string (`late is region > 'M'`) orders that string.
         if (!this.leavesNotString(f.e, source)) this.noColumnsOnly();
         const reads = fieldPathsIn(f.e);
         // An expression that names no field it reads (a composite's field,
         // resolved per member at compile) has no path a probe could read:
         // which member a query resolves to depends on the whole query.
         if (reads.length === 0) this.entryPathsComplete = false;
         for (const p of reads) {
            // The columns a computed field reads are what its comparison
            // compares: a probe reads their collation by these paths.
            if (entry) this.recordEntryPath([...joins, ...p], source, p);
            else this.entryPathsComplete = false;
            this.resolve(source, p, along, joins, entry);
         }
         return;
      }
      if (f.join !== undefined) {
         // A gate comparing a join itself reads no column it can name.
         this.unresolved = true;
         return;
      }
      // A stage output of a source whose own table the answer reads is a
      // column of that table: its build evaluated the stage, in the source's
      // own warehouse as live does, so the read compares only the stored
      // column, as for any other column. A stage computed when the table is
      // read (a query-shaped source over a stored one) is followed back.
      if (
         (source as { query?: unknown } | undefined)?.query !== undefined &&
         !this.isStored(source)
      ) {
         this.throughStages(source, stored, along, joins);
         return;
      }
      const flattened =
         joins.length === 0 ? [] : along.map((n) => [...joins, n].join("__"));
      this.columns.push([...new Set([...along, ...flattened])]);
      // The names its table may hold it under: those it goes by here, at
      // its source, never one the gate's chain gave it downstream.
      const here = [...new Set([name, stored])];
      this.columnHeld.push([
         ...new Set([
            ...here,
            ...(joins.length === 0
               ? []
               : here.map((n) => [...joins, n].join("__"))),
         ]),
      ]);
      this.columnOrigins.push(tableColumnOf(source, stored));
      this.columnUpstreams.push(this.upstreamOf(source));
   }

   /**
    * One stage's step back: what each wanted output reads in its input.
    * `own`: the stage is the caller's own query's, so a window function's
    * output is read through what orders and partitions it, and a rename
    * (`value is category`) as the field it names.
    */
   private stepBack(
      byName: Map<string, FieldLike>,
      wanted: Wanted[],
      own?: Stage,
   ): Wanted[] {
      const next: Wanted[] = [];
      for (const w of wanted) {
         if (w.path.length !== 1 || this.tooDeep()) {
            this.unresolved = true;
            continue;
         }
         const qf = byName.get(w.path[0]);
         this.names.add(w.path[0]);
         const chain = [...w.chain, w.path[0]];
         if (qf === undefined) {
            this.unresolved = true;
         } else if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            next.push({ path: qf.path as string[], chain });
         } else if (own !== undefined && bareFieldPath(qf.e) !== undefined) {
            next.push({ path: bareFieldPath(qf.e)!, chain });
         } else if (own !== undefined && isAnalytic(qf.expressionType)) {
            // Its value follows the order of the strings it is ordered and
            // partitioned by (`row_number()` over `order_by: value`), so it
            // compares them as an ordering does.
            this.equalityOnly = false;
            this.noColumnsOnly();
            const read = this.windowReads(qf, own, byName);
            if (read === undefined) this.unresolved = true;
            else for (const p of read) next.push({ path: p, chain });
         } else if (qf.e !== undefined) {
            if (!equalityOnlyExpr(qf.e)) this.equalityOnly = false;
            // A stage's expression reads the stage's input, not typed here,
            // and has no path from the entry point.
            if (!this.leavesNotString(qf.e, undefined)) {
               this.noColumnsOnly();
            }
            this.entryPathsComplete = false;
            const read = fieldPathsIn(qf.e);
            if (read.length === 0) this.unresolved = true;
            for (const p of read) next.push({ path: p, chain });
         } else {
            this.unresolved = true;
         }
      }
      return next;
   }

   /**
    * What a window function's output (`scalar_analytic`) reads in its
    * stage's input: the fields its arguments name, and through the stage's
    * own outputs, what it is partitioned and ordered by (its own `order_by:`
    * and the stage's, which a window without one follows). Undefined when it
    * reads anything else: an aggregate, another window function, an output
    * the stage does not hold.
    */
   private windowReads(
      qf: FieldLike,
      stage: Stage,
      byName: Map<string, FieldLike>,
   ): string[][] | undefined {
      if (qf.expressionType !== "scalar_analytic") return undefined;
      const paths: string[][] = [];
      const outputs = new Set<string>();
      let readable = true;
      const visit = (x: unknown, depth: number): void => {
         if (depth > 64) readable = false;
         if (!readable || x === null || typeof x !== "object") return;
         if (Array.isArray(x)) {
            for (const y of x) visit(y, depth + 1);
            return;
         }
         const n = x as {
            node?: unknown;
            path?: unknown;
            name?: unknown;
            expressionType?: unknown;
            partitionBy?: unknown;
         };
         if (n.node === "aggregate" || n.expressionType === "aggregate") {
            readable = false;
            return;
         }
         if (n.node === "field" && Array.isArray(n.path)) {
            paths.push(n.path as string[]);
         } else if (n.node === "outputField" && typeof n.name === "string") {
            outputs.add(n.name);
         }
         for (const p of asArray(n.partitionBy)) outputs.add(String(p));
         for (const [k, v] of Object.entries(x)) {
            // A function's overload holds its SQL per dialect, no field.
            if (k !== "overload") visit(v, depth + 1);
         }
      };
      visit(qf.e, 0);
      const order = asArray(stage.queryFields).map((f) => {
         const g = f as FieldLike;
         return g.type === "fieldref" && Array.isArray(g.path)
            ? String((g.path as unknown[])[(g.path as unknown[]).length - 1])
            : activeName(g);
      });
      for (const o of asArray(stage.orderBy)) {
         const key = (o as { field?: unknown }).field;
         const name = typeof key === "number" ? order[key - 1] : key;
         if (typeof name !== "string") return undefined;
         outputs.add(name);
      }
      if (!readable) return undefined;
      for (const name of outputs) {
         const out = byName.get(name);
         this.names.add(name);
         if (out === undefined || out === qf) return undefined;
         if (out.type === "fieldref" && Array.isArray(out.path)) {
            paths.push(out.path as string[]);
            continue;
         }
         const kind = out.expressionType ?? "scalar";
         if (out.e === undefined || kind !== "scalar") return undefined;
         const bare = bareFieldPath(out.e);
         if (bare !== undefined) {
            paths.push(bare);
            continue;
         }
         // A computed string has no path from the entry point.
         this.entryPathsComplete = false;
         paths.push(...fieldPathsIn(out.e));
      }
      return paths;
   }

   /** Follow an output field of a query-shaped source back to its base. */
   private throughStages(
      source: unknown,
      output: string,
      chain: readonly string[],
      joins: readonly string[],
      /** The stage whose output `output` names; the last one by default. */
      fromStage?: number,
      /**
       * The query is the caller's own, run on the entry point: what its first
       * stage reads is an entry path.
       */
      entry = false,
   ): void {
      const query = (source as { query: QueryLike }).query;
      const stages = (Array.isArray(query.pipeline) ? query.pipeline : []) as {
         queryFields?: unknown[];
      }[];
      if (stages.length === 0) {
         this.unresolved = true;
         return;
      }
      let wanted: Wanted[] = [{ path: [output], chain: [...chain] }];
      for (let i = fromStage ?? stages.length - 1; i >= 0; i--) {
         wanted = this.stepBack(
            this.stageFields(stages[i]),
            wanted,
            entry ? (stages[i] as Stage) : undefined,
         );
         // An earlier stage's output is one name; only the first stage reads
         // the source, through a join path or a name.
         if (i > 0 && wanted.some((n) => n.path.length !== 1)) {
            this.unresolved = true;
         }
      }
      const base = this.baseOf(query);
      if (base === undefined) {
         this.unresolved = true;
         return;
      }
      for (const w of wanted) {
         if (entry) this.entryPaths.push([...joins, ...w.path]);
         this.resolve(base, w.path, w.chain, joins, entry);
      }
   }

   /**
    * The `where:` terms that scope the rows read from `source`, each field
    * path read by `at` (which resolves it from where the walk started,
    * through the joins that reached `source`). At a source whose table the
    * answer reads, its own query (the base it runs on, and each stage's
    * `where:`) is not walked: the build applied it before the table was
    * written. Everything applied when the table is read is still judged: the
    * source's own `where:` (a term that reads a given is never in the build,
    * and a `#@ persist` source's never is), its joins' own `where:`, and its
    * composite members'. A source that extends it judges what it inherits.
    */
   scope(
      source: unknown,
      depth: number,
      at: (path: readonly string[]) => void,
      /** `at` resolves from `source` itself, through no join. */
      own: boolean,
      /** `source` is joined, and the answer's compile re-rooted it on its table. */
      onTable = false,
   ): void {
      if (depth > 32 || source === null || typeof source !== "object") return;
      const s = source as {
         sourceID?: unknown;
         filterList?: unknown;
         query?: QueryLike;
      };
      for (const f of Array.isArray(s.filterList) ? s.filterList : []) {
         this.scoped = true;
         const e = (f as { e?: unknown }).e;
         if (exprHasDoubleLiteral(e)) this.doubleLiteral = true;
         if (!this.equalityOrNotString(e, source)) this.equalityOnly = false;
         if (!this.leavesNotString(e, source)) this.noColumnsOnly();
         for (const p of fieldPathsIn(e)) {
            if (depth === 0) this.recordEntryPath(p, source);
            else this.entryPathsComplete = false;
            at(p);
         }
      }
      this.scopeMembers(source, depth, at, own);
      this.scopeJoins(source, depth, at);
      if (s.query !== undefined && !onTable && !this.isStored(source)) {
         this.scopeQuery(source, s.query, depth);
      }
   }

   /** A composite's members: each one's terms, on its own fields. */
   private scopeMembers(
      source: unknown,
      depth: number,
      at: (path: readonly string[]) => void,
      own: boolean,
   ): void {
      const s = source as { type?: unknown; sources?: unknown };
      if (s.type !== "composite" || !Array.isArray(s.sources)) return;
      // A member's terms read the member's own fields; reached through a
      // join, they are read through that join's path.
      for (const m of s.sources) {
         this.scope(
            m,
            depth + 1,
            own ? (p) => this.resolve(m, p, []) : at,
            own,
         );
      }
   }

   /**
    * Each joined source's own `where:`, which filters the rows the join
    * reaches. A joined source the answer's compile re-rooted on its table is
    * read, if at all, from that table, whose build applied its query, as an
    * answer that reads it already holds ({@link isStored}); one the answer
    * does not read is in no SQL it runs. Either way its own query is not
    * walked; what is applied on read (its `where:`, its joins') still is.
    */
   private scopeJoins(
      source: unknown,
      depth: number,
      at: (path: readonly string[]) => void,
   ): void {
      const fields = (source as { fields?: unknown }).fields;
      for (const f of (Array.isArray(fields) ? fields : []) as FieldLike[]) {
         if (f.join === undefined) continue;
         const name = activeName(f);
         const id = (f as { sourceID?: unknown }).sourceID;
         const onTable = typeof id === "string" && this.rerooted.has(id);
         this.scope(f, depth + 1, (p) => at([name, ...p]), false, onTable);
      }
   }

   /**
    * A query-shaped source's base's terms and each stage's own (its `where:`,
    * `having:` and each filtered measure's `{ where: … }`), a later stage's
    * read back through the earlier ones.
    */
   private scopeQuery(source: unknown, query: QueryLike, depth: number): void {
      const base = this.baseOf(query);
      const atBase = (p: readonly string[]) => {
         if (base === undefined) this.unresolved = true;
         else this.resolve(base, p, []);
      };
      if (base === undefined) this.unresolved = true;
      else this.scope(base, depth + 1, atBase, true);
      const stages = Array.isArray(query.pipeline) ? query.pipeline : [];
      stages.forEach((stage, i) => {
         const { filterList, queryFields } = stage as {
            filterList?: unknown;
            queryFields?: unknown;
         };
         const terms = [
            ...asArray(filterList).map((f) => (f as { e?: unknown }).e),
            ...asArray(queryFields).flatMap((qf) =>
               filteredTerms((qf as { e?: unknown }).e),
            ),
         ];
         for (const e of terms) {
            this.scoped = true;
            if (!equalityOnlyExpr(e)) this.equalityOnly = false;
            this.entryPathsComplete = false;
            // A stage's term reads the stage's fields, not typed here.
            this.noColumnsOnly();
            for (const p of fieldPathsIn(e)) {
               if (i === 0) atBase(p);
               else if (p.length === 1) {
                  this.throughStages(source, p[0], [], [], i - 1);
               } else this.unresolved = true;
            }
         }
      });
   }

   /**
    * The string comparisons the caller's own query makes on the rows it
    * reads (`where:`, `having:`, a filtered measure's `{ where: … }`, a
    * view's or a nest's filter), on every stage from `fromStage` on: what an
    * answer re-applies to a stored table, as the scope is. A term that
    * compares no string is not followed (a stored collation cannot change
    * it); every other term's fields are, as a scope's are, its first-stage
    * reads as entry paths. `namedMeasures`: a measure the model names is
    * evaluated when the table is read, so its filter is followed too (not on
    * a rollup, whose build applied each measure it stores).
    */
   queryFilters(
      entry: unknown,
      pipeline: readonly unknown[],
      fromStage: number,
      namedMeasures: boolean,
   ): void {
      const stages = pipeline as Stage[];
      const ctx: FilterContext = {
         entry,
         pipeline: stages,
         namedMeasures,
         followed: new Set(),
         fromStage,
         base:
            fromStage === 0
               ? entry
               : (stages[fromStage - 1]?.outputStruct ?? {}),
      };
      ctx.pipeline.forEach((stage, i) => {
         if (i >= fromStage) this.stageFilters(ctx, stage, i);
      });
   }

   /**
    * One stage's terms and its fields' filters: stage `i` of the query reads
    * the entry point (0) or the previous stage's output, as a nest in it
    * does in its own first stage. `prior`: the stages whose output this
    * stage reads, from the entry point. A nest's later stage (`nested`) is
    * read as unresolved unless it compares no string.
    */
   private stageFilters(
      ctx: FilterContext,
      stage: Stage,
      i: number,
      prior: readonly Stage[] = ctx.pipeline.slice(0, i),
      nested = false,
   ): void {
      const term = (raw: unknown) => {
         // A `having:` names the stage's own outputs: read each as what it is.
         // A later stage's input is an earlier stage's output, whose fields
         // carry no expression of their own: an aggregate output there is
         // read as what it reads, for `stageTerm` to follow back through
         // the earlier stages.
         const input = nested
            ? undefined
            : prior.length === 0
              ? ctx.entry
              : LATER_STAGE;
         const e = this.outputsResolved(raw, stage, input);
         if (nested) this.nestTerm(ctx, e, prior);
         else if (prior.length === 0) this.entryTerm(ctx, e, []);
         else this.stageTerm(ctx, e, i);
      };
      for (const f of asArray(stage.filterList)) term((f as { e?: unknown }).e);
      for (const qf of asArray(stage.queryFields) as (FieldLike & {
         pipeline?: unknown;
      })[]) {
         if (qf.type === "turtle" && Array.isArray(qf.pipeline)) {
            const nest = qf.pipeline as Stage[];
            nest.forEach((s, j) =>
               j === 0
                  ? this.stageFilters(ctx, s, i, prior, nested)
                  : this.stageFilters(
                       ctx,
                       s,
                       j,
                       [...prior, ...nest.slice(0, j)],
                       true,
                    ),
            );
         } else if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            if (prior.length === 0 && !nested) {
               this.namedMeasure(ctx, qf.path as string[]);
            }
         } else if (qf.e !== undefined) {
            for (const t of filteredTerms(qf.e)) term(t);
            if (prior.length === 0 && !nested) {
               for (const p of fieldPathsIn(qf.e)) this.namedMeasure(ctx, p);
            }
         }
      }
   }

   /**
    * `e` with each of `stage`'s outputs it names (`node: "outputField"`)
    * replaced by what that output is: the field it references, or its own
    * expression. One that is neither is left as it is, and read unresolved.
    * `input`: what the stage reads, on which an aggregate output is judged.
    */
   private outputsResolved(
      e: unknown,
      stage: Stage,
      input: unknown,
      depth = 0,
   ): unknown {
      if (depth > 64 || e === null || typeof e !== "object") return e;
      if (Array.isArray(e)) {
         return e.map((x) => this.outputsResolved(x, stage, input, depth + 1));
      }
      const n = e as { node?: unknown; name?: unknown };
      if (n.node === "outputField") {
         const qf = this.stageFields(stage).get(String(n.name));
         if (qf?.type === "fieldref" && Array.isArray(qf.path)) {
            return { node: "field", path: qf.path };
         }
         // An aggregate that is not a string, and whose value compares none
         // on the stage's input (a sum of a `pick` over a string ordering
         // compares one), compares as a number does; its own filters are
         // read from the stage's fields. Any other is read as what it is.
         const aggregate =
            qf?.e !== undefined &&
            (qf as { expressionType?: unknown }).expressionType ===
               "aggregate" &&
            nonStringType(qf.type);
         if (aggregate && input === LATER_STAGE) {
            const reads = this.laterAggregateReads(qf!.e, stage);
            if (reads !== undefined) return reads;
         } else if (
            aggregate &&
            input !== undefined &&
            this.valueComparesNoString(qf!.e, input)
         ) {
            return { node: "numberLiteral", literal: "0" };
         }
         if (qf?.e !== undefined) {
            return this.outputsResolved(qf.e, stage, input, depth + 1);
         }
         this.unresolved = true;
         return e;
      }
      return Object.fromEntries(
         Object.entries(e).map(([k, v]) => [
            k,
            this.outputsResolved(v, stage, input, depth + 1),
         ]),
      );
   }

   /**
    * What an aggregate output of a later stage reads, as one term the
    * earlier stages can be followed back through: each field it aggregates,
    * each of its filters' terms, and the stage's grouping keys (a count
    * grouped by a string counts what that string's comparison groups), as
    * `stageOutputsCompareNoString` reads a stage's aggregate. Undefined when
    * a key is not a plain expression (a window function, a nest).
    */
   private laterAggregateReads(e: unknown, stage: Stage): unknown | undefined {
      const parts: unknown[] = [];
      if (!this.aggregateReads(e, undefined, [], parts, 0)) return undefined;
      for (const qf of asArray(stage.queryFields) as (FieldLike & {
         expressionType?: unknown;
      })[]) {
         if (qf.expressionType === "aggregate") continue;
         if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            parts.push({ node: "field", path: qf.path });
         } else if (
            qf.e !== undefined &&
            (qf.expressionType === undefined || qf.expressionType === "scalar")
         ) {
            parts.push(qf.e);
         } else {
            return undefined;
         }
      }
      return { node: "()", parts };
   }

   /** A term on the entry point's fields, read from the join at `prefix`. */
   private entryTerm(ctx: FilterContext, e: unknown, prefix: string[]): void {
      const owner =
         prefix.length === 0 ? ctx.entry : this.fieldOn(ctx.entry, prefix);
      const paths = fieldPathsIn(e).map((p) => [...prefix, ...p]);
      // A measure's value compares as a number does; its own filters are
      // followed as terms of their own.
      const measure = (p: string[]) => {
         const f = this.fieldOn(ctx.entry, p);
         return f?.expressionType === "aggregate" && nonStringType(f.type);
      };
      for (const p of paths) if (measure(p)) this.namedMeasure(ctx, p);
      if (this.comparesNoStringThroughScalars(e, owner)) return;
      this.scoped = true;
      this.comparesNoString = false;
      if (!this.onlyColumnComparisons(e, owner))
         this.comparesOnlyColumns = false;
      if (!this.equalityOrNotString(e, owner)) this.equalityOnly = false;
      for (const p of paths) {
         // A measure whose value compares no string has its filters followed
         // as terms of their own; any other is read as a field is.
         if (
            measure(p) &&
            this.valueComparesNoString(
               this.fieldOn(ctx.entry, p)?.e,
               p.length === 1
                  ? ctx.entry
                  : this.fieldOn(ctx.entry, p.slice(0, -1)),
            )
         ) {
            continue;
         }
         this.recordEntryPath(p, ctx.entry);
         this.resolve(ctx.entry, p, [], [], true);
      }
   }

   /**
    * Whether a measure's value compares no string: each filter it applies
    * and what it aggregates and combines ({@link valueComparesNoString}).
    */
   private measureComparesNoString(
      e: unknown,
      source: unknown,
      depth = 0,
   ): boolean {
      if (depth > 32) return false;
      return (
         filteredTerms(e).every((t) =>
            this.comparesNoStringThroughScalars(t, source, depth + 1),
         ) && this.valueComparesNoString(e, source, depth + 1)
      );
   }

   /**
    * Whether a measure's expression, its filters aside, compares no string:
    * an aggregate of a field read as it is, or of an expression comparing no
    * string (`sum(pick 1 when category > 'M' else 0)` compares one), and
    * arithmetic over those and over other measures, each read through its
    * own definition, filters included. Anything else reads false.
    */
   private valueComparesNoString(
      e: unknown,
      source: unknown,
      depth = 0,
   ): boolean {
      if (depth > 32 || e === null || typeof e !== "object") return false;
      const n = e as {
         node?: unknown;
         path?: unknown;
         e?: unknown;
         kids?: Record<string, unknown>;
      };
      switch (n.node) {
         case "numberLiteral":
         case "null":
            return true;
         case "aggregate": {
            const arg = n.e as { node?: unknown } | undefined;
            // `count()` aggregates no field.
            if (arg === undefined || arg.node === "") return true;
            // A sum or an average adds what it aggregates; any other
            // aggregate compares it (`count(category)` counts the distinct
            // values a collation tells apart, `max` orders them), so that
            // must be no string at all.
            const fn = (n as { function?: unknown }).function;
            return fn === "sum" || fn === "avg"
               ? this.valueComparesNoString(arg, source, depth + 1)
               : this.comparesNoStringThroughScalars(arg, source, depth + 1);
         }
         case "filteredExpr":
            return this.valueComparesNoString(n.kids?.e, source, depth + 1);
         case "field": {
            const path = n.path as string[];
            const f = Array.isArray(path)
               ? this.fieldOn(source, path)
               : undefined;
            if (f === undefined) return false;
            if (f.expressionType === "aggregate" && f.e !== undefined) {
               const owner =
                  path.length === 1
                     ? source
                     : this.fieldOn(source, path.slice(0, -1));
               return this.measureComparesNoString(f.e, owner, depth + 1);
            }
            // A value read as it is: its nulls and its value, as a null test
            // of it reads them (a computed one through what computes it).
            return this.comparesNoStringThroughScalars(
               { node: "is-null", e },
               source,
               depth + 1,
            );
         }
         case "+":
         case "-":
         case "*":
         case "/":
         case "%":
            return (
               this.valueComparesNoString(n.kids?.left, source, depth + 1) &&
               this.valueComparesNoString(n.kids?.right, source, depth + 1)
            );
         case "unary-":
         case "()":
            return this.valueComparesNoString(n.e, source, depth + 1);
         default:
            return this.comparesNoStringThroughScalars(e, source, depth + 1);
      }
   }

   /**
    * Whether `e` compares no string, reading each computed field it names
    * through what computes it: a dimension through its own expression, and
    * an output of a query-shaped source whose table the answer does not read
    * through the stage that computes it. A field's type says what it yields,
    * not what it compares (`is_books is category = 'books'` and `select: sb
    * is category = 'books'` are booleans), and `leavesNotString` reads only
    * the type. A measure is read through its definition
    * ({@link measureComparesNoString}).
    */
   private comparesNoStringThroughScalars(
      e: unknown,
      source: unknown,
      depth = 0,
   ): boolean {
      if (depth > 32 || !this.leavesNotString(e, source)) return false;
      return fieldPathsIn(e).every((p) => {
         const f = this.fieldOn(source, p);
         if (f === undefined) return false;
         const owner =
            p.length === 1 ? source : this.fieldOn(source, p.slice(0, -1));
         if (f.e !== undefined) {
            // A measure is judged at its definition, never taken on trust.
            return f.expressionType === "aggregate"
               ? this.measureComparesNoString(f.e, owner, depth + 1)
               : this.comparesNoStringThroughScalars(f.e, owner, depth + 1);
         }
         const query = (owner as { query?: QueryLike } | undefined)?.query;
         if (query === undefined || this.isStored(owner)) return true;
         const base = this.baseOf(query);
         const stages = asArray(query.pipeline) as Stage[];
         return (
            base !== undefined &&
            stages.length > 0 &&
            this.stageOutputsCompareNoString(
               { node: "field", path: [p[p.length - 1]] },
               stages,
               base,
               depth + 1,
            )
         );
      });
   }

   /**
    * Whether `e`, which names the outputs of the last of `stages` (a query
    * on `base`), compares no string: each output is replaced by what
    * computes it, back to `base`'s own fields. An aggregate reads what it
    * aggregates, its filters, and the stage's grouping keys (`n is count()`
    * grouped by a string counts what that string's comparison groups). An
    * output that cannot be followed (a nest, an analytic) compares a string.
    */
   private stageOutputsCompareNoString(
      e: unknown,
      stages: readonly Stage[],
      base: unknown,
      depth = 0,
   ): boolean {
      if (depth > 32) return false;
      if (stages.length === 0) {
         return this.comparesNoStringThroughScalars(e, base, depth);
      }
      const last = stages.length - 1;
      const input = last === 0 ? base : undefined;
      const outputs = asArray(stages[last].queryFields) as (FieldLike & {
         expressionType?: unknown;
      })[];
      const aggregate = (qf: (typeof outputs)[number]) =>
         qf.expressionType === "aggregate" ||
         (qf.type === "fieldref" &&
            Array.isArray(qf.path) &&
            this.fieldOn(input, qf.path as string[])?.expressionType ===
               "aggregate");
      const scalar = (qf: (typeof outputs)[number]): unknown => {
         if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            return { node: "field", path: qf.path };
         }
         const kind = qf.expressionType;
         return qf.e !== undefined && (kind === undefined || kind === "scalar")
            ? qf.e
            : undefined;
      };
      const keys = outputs.filter((qf) => !aggregate(qf)).map(scalar);
      const byName = this.stageFields(stages[last]);
      const sub = withFields(e, (path) => {
         const qf = path.length === 1 ? byName.get(path[0]) : undefined;
         if (qf === undefined) return undefined;
         if (!aggregate(qf)) return scalar(qf);
         const parts: unknown[] = [];
         const measure =
            qf.type === "fieldref" ? { node: "field", path: qf.path } : qf.e;
         if (!this.aggregateReads(measure, input, [], parts, depth)) {
            return undefined;
         }
         if (keys.some((k) => k === undefined)) return undefined;
         return { node: "()", parts: [...parts, ...keys] };
      });
      return (
         sub !== undefined &&
         this.stageOutputsCompareNoString(
            sub,
            stages.slice(0, last),
            base,
            depth + 1,
         )
      );
   }

   /**
    * What an aggregate expression reads, into `out`: each field it
    * aggregates, a named measure through its own expression, and each
    * filter's terms; false when it is too deep to read.
    */
   private aggregateReads(
      e: unknown,
      source: unknown,
      prefix: readonly string[],
      out: unknown[],
      depth: number,
   ): boolean {
      if (depth > 32) return false;
      const under = (t: unknown) =>
         withFields(t, (p) => ({ node: "field", path: [...prefix, ...p] }));
      for (const t of filteredTerms(e)) out.push(under(t));
      for (const p of fieldPathsIn(e)) {
         const path = [...prefix, ...p];
         const f = this.fieldOn(source, path);
         if (f?.expressionType === "aggregate" && f.e !== undefined) {
            if (
               !this.aggregateReads(
                  f.e,
                  source,
                  path.slice(0, -1),
                  out,
                  depth + 1,
               )
            ) {
               return false;
            }
         } else {
            out.push({ node: "field", path });
         }
      }
      return true;
   }

   /** A term of a later stage, on the previous stage's output. */
   private stageTerm(ctx: FilterContext, e: unknown, i: number): void {
      const input = ctx.pipeline[i - 1]?.outputStruct;
      const prior = ctx.pipeline.slice(ctx.fromStage, i);
      if (this.stageOutputsCompareNoString(e, prior, ctx.base)) return;
      this.scoped = true;
      this.noColumnsOnly();
      if (!this.equalityOrNotString(e, input)) this.equalityOnly = false;
      const query = { query: { structRef: ctx.entry, pipeline: ctx.pipeline } };
      for (const p of fieldPathsIn(e)) {
         if (p.length !== 1) this.unresolved = true;
         else this.throughStages(query, p[0], [], [], i - 1, true);
      }
   }

   /**
    * A term of a nest's own later stage, on the stages before it (`prior`,
    * from the query's first): unresolved unless it compares no string.
    */
   private nestTerm(
      ctx: FilterContext,
      e: unknown,
      prior: readonly Stage[],
   ): void {
      const followed = prior.slice(ctx.fromStage);
      if (this.stageOutputsCompareNoString(e, followed, ctx.base)) return;
      this.scoped = true;
      this.noColumnsOnly();
      this.unresolved = true;
   }

   /** A measure the query reads by name: its filters, as the entry point's terms. */
   private namedMeasure(ctx: FilterContext, path: readonly string[]): void {
      if (!ctx.namedMeasures) return;
      const key = path.join(".");
      if (ctx.followed.has(key) || this.tooDeep()) return;
      ctx.followed.add(key);
      const f = this.fieldOn(ctx.entry, path);
      if (f?.expressionType !== "aggregate" || f.e === undefined) return;
      const prefix = path.slice(0, -1);
      for (const t of filteredTerms(f.e)) this.entryTerm(ctx, t, prefix);
      // A measure built from another reads that one's filters too.
      for (const p of fieldPathsIn(f.e))
         this.namedMeasure(ctx, [...prefix, ...p]);
   }

   // The result walk.

   /** A value of collation `src` compared as `use` needs. */
   private consume(src: Src, use: Use): void {
      if (use === "order") this.ordered.consume(src);
      else if (use === "group") this.grouped.consume(src);
   }

   /**
    * Whether a column of `owner` is known to be read live, so no stored
    * table's collation can change it: the answer names the sources whose
    * tables it reads by ID, and `owner` is a table or SQL source of its own
    * whose ID is not one of them (the parent beside a joined rollup, say).
    * A query-shaped source, one with no ID, or an answer that names no
    * source is not known live: its columns are judged. The stored-side
    * check still judges such a column wherever a stored table holds it.
    */
   knownLive(owner: unknown): boolean {
      if (this.storedSources.size === 0) return false;
      const s = owner as
         | { sourceID?: unknown; query?: unknown; type?: unknown }
         | undefined;
      if (typeof s?.sourceID !== "string" || s.query !== undefined) {
         return false;
      }
      if (this.storedSources.has(s.sourceID) || this.isStored(owner)) {
         return false;
      }
      return s.type === "table" || s.type === "sql_select";
   }

   /** Every stage of `pipeline` from `fromStage` on, read from `input`. */
   pipeline(
      stages: readonly Stage[],
      input: Scope,
      options: {
         fromStage: number;
         /** A stage only whose ordering is judged: a stored result's own. */
         orderOnly?: number;
         /** An inner query of a source: its outer query orders the rows. */
         inner?: boolean;
      },
   ): void {
      let scope = input;
      stages.forEach((stage, i) => {
         const last = i === stages.length - 1 && options.inner !== true;
         if (i < options.fromStage || i === options.orderOnly) {
            this.storedStages.add(stage);
         }
         if (i === options.orderOnly) {
            this.ordering(stage, scope, last, false);
         } else if (i >= options.fromStage) {
            this.stage(stage, scope, last);
         }
         scope = { kind: "stage", stage, input: scope };
      });
   }

   /** One stage: its fields, its nests, its filters' joins, its ordering. */
   private stage(stage: Stage, input: Scope, last: boolean): void {
      if (stage.type === "index") {
         // An `index:` groups each field's values and ranges them: each is
         // read as ordered, the stricter need.
         for (const qf of asArray(stage.indexFields) as FieldLike[]) {
            this.consume(this.queryField(qf, input, "judge", stage), "order");
         }
         for (const f of asArray(stage.filterList)) {
            this.condition((f as { e?: unknown }).e, input, stage);
         }
         return;
      }
      if (stage.type !== "reduce" && stage.type !== "project") {
         this.unresolved = true;
         return;
      }
      let analytic = false;
      for (const qf of asArray(stage.queryFields) as FieldLike[]) {
         if (qf.type === "turtle") {
            // A nest reads the stage's input; its rows are ordered arrays.
            this.pipeline(asArray(qf.pipeline) as Stage[], input, {
               fromStage: 0,
            });
            continue;
         }
         const kind = this.kindOf(qf, input);
         if (isAnalytic(kind)) analytic = true;
         const src = this.queryField(qf, input, "judge", stage);
         if (
            stage.type === "reduce" &&
            !isAggregateExpression(kind) &&
            !isAnalytic(kind)
         ) {
            this.consume(src, "group");
         }
      }
      for (const f of asArray(stage.filterList)) {
         this.condition((f as { e?: unknown }).e, input, stage);
      }
      this.ordering(stage, input, last, analytic);
   }

   /**
    * The stage's ordering, where it decides something: the last stage (of
    * the query or a nest), a stage with a `limit`, or one whose window
    * functions follow it. A stage that returns one row orders nothing.
    */
   private ordering(
      stage: Stage,
      input: Scope,
      last: boolean,
      analytic: boolean,
   ): void {
      const orderBy = asArray(stage.orderBy);
      if (orderBy.length === 0 || stage.isRepeated === false) return;
      if (!last && stage.limit === undefined && !analytic) return;
      const fields = this.stageFields(stage);
      const names = [...fields.keys()];
      for (const o of orderBy) {
         const key = (o as { field?: unknown }).field;
         const name = typeof key === "number" ? names[key - 1] : key;
         const qf = typeof name === "string" ? fields.get(name) : undefined;
         if (qf === undefined) {
            this.unresolved = true;
            continue;
         }
         // The key is the stage's own output, judged with its fields (or
         // computed by a stored result's build): only its collation is read.
         this.consume(this.queryField(qf, input, "trace", stage), "order");
      }
   }

   /** Whether a stage field is a dimension, a measure or a calculation. */
   private kindOf(qf: FieldLike, input: Scope): unknown {
      if (qf.type !== "fieldref") return qf.expressionType ?? "scalar";
      if (input.kind === "stage") return "scalar";
      const path = asArray(qf.path) as string[];
      let at: unknown = input.source;
      let f: FieldLike | undefined;
      for (const name of path) {
         f = this.fieldsOf(at).get(name);
         if (f === undefined) return undefined;
         at = f;
      }
      return f?.expressionType ?? "scalar";
   }

   /** One of a stage's fields, read from the stage's input: its collation. */
   private queryField(
      qf: FieldLike,
      input: Scope,
      mode: Mode,
      stage: Stage,
   ): Src {
      // The stage's output name is one more the value goes by (a stored
      // result's table holds its outputs by it).
      const output = qf.as ?? qf.name;
      if (qf.type === "fieldref" && Array.isArray(qf.path)) {
         return alias(this.field(input, qf.path as string[], mode), output);
      }
      if (qf.type === "turtle") return NONE;
      if (qf.e !== undefined) {
         if (mode === "trace" && nonStringType(qf.type)) return NONE;
         const src = this.expr(qf.e, input, mode, stage);
         return nonStringType(qf.type) ? NONE : alias(src, output);
      }
      this.unresolved = true;
      return NONE;
   }

   /** A field path read in `scope`: the collation of its value. */
   field(scope: Scope, path: readonly string[], mode: Mode): Src {
      if (this.tooDeep() || path.length === 0) {
         this.unresolved = true;
         return NONE;
      }
      if (scope.kind === "stage") {
         const qf =
            path.length === 1
               ? this.stageFields(scope.stage).get(path[0])
               : undefined;
         if (qf === undefined) {
            this.unresolved = true;
            return NONE;
         }
         // A stage's output was computed by that stage, which is judged on
         // its own: only the collation its value carries is traced.
         return this.queryField(qf, scope.input, "trace", scope.stage);
      }
      let owner = scope.source;
      const prefix = [...scope.prefix];
      for (const name of path.slice(0, -1)) {
         const j = this.fieldsOf(owner).get(name);
         if (j === undefined || j.join === undefined) {
            this.unresolved = true;
            return NONE;
         }
         if (mode === "judge") this.join(owner, j, prefix, scope.entry);
         owner = j;
         prefix.push(name);
      }
      const last = path[path.length - 1];
      const f = this.fieldsOf(owner).get(last);
      if (f === undefined) {
         this.unresolved = true;
         return NONE;
      }
      const at: Scope = {
         kind: "source",
         source: owner,
         prefix,
         entry: scope.entry,
      };
      if (f.e !== undefined) {
         if (mode === "trace" && nonStringType(f.type)) return NONE;
         const src = this.expr(f.e, at, mode, undefined);
         return nonStringType(f.type) ? NONE : alias(src, last);
      }
      if (f.join !== undefined) return NONE;
      const query = (owner as { query?: unknown }).query;
      if (query !== undefined && !this.isStored(owner)) {
         // A stage output of a query-shaped source computed when the table
         // is read: its query is judged (once its source is reached), and
         // the output traced back.
         if (mode === "judge") this.inner(owner);
         const stages = asArray(
            (query as { pipeline?: unknown }).pipeline,
         ) as Stage[];
         const base = this.baseOf(query as { structRef?: unknown });
         if (stages.length === 0 || base === undefined) {
            this.unresolved = true;
            return NONE;
         }
         let s: Scope = {
            kind: "source",
            source: base,
            prefix: [],
            entry: false,
         };
         for (const stage of stages) s = { kind: "stage", stage, input: s };
         // A rename keeps the stage output's own name.
         return alias(
            this.field(
               s,
               [typeof f.name === "string" ? f.name : last],
               "trace",
            ),
            last,
         );
      }
      return nonStringType(f.type)
         ? NONE
         : column(
              [...prefix, last],
              scope.entry,
              this.knownLive(owner),
              this.upstreamOf(owner),
              f.name,
           );
   }

   /** Judge each join `path` names from `scope` (an aggregate's `structPath`). */
   private joinsAlong(scope: Scope, path: unknown): void {
      if (scope.kind !== "source" || !Array.isArray(path)) return;
      let owner = scope.source;
      const prefix = [...scope.prefix];
      for (const name of path as unknown[]) {
         const j = this.fieldsOf(owner).get(String(name));
         if (j === undefined || j.join === undefined) {
            this.unresolved = true;
            return;
         }
         this.join(owner, j, prefix, scope.entry);
         owner = j;
         prefix.push(String(name));
      }
   }

   /**
    * A join the query reaches: its `on` compares by equality, and its
    * primary key (and its owner's) is how a fanned-out aggregate counts
    * distinct rows.
    */
   private join(
      owner: unknown,
      j: FieldLike,
      prefix: readonly string[],
      entry: boolean,
   ): void {
      if (this.joined.has(j)) return;
      this.joined.add(j);
      const at: Scope = { kind: "source", source: owner, prefix, entry };
      this.inner(j);
      if (j.onExpression !== undefined) {
         this.condition(j.onExpression, at, undefined);
      }
      const name = activeName(j);
      if (typeof j.primaryKey === "string") {
         this.consume(this.field(at, [name, j.primaryKey], "trace"), "group");
      }
      const own = (owner as { primaryKey?: unknown }).primaryKey;
      if (typeof own === "string") {
         this.consume(this.field(at, [own], "trace"), "group");
      }
   }

   /**
    * A query-shaped source's own query, computed when its base is read
    * unless its own table is: judged once, however it is reached (the entry
    * point, a join, a field).
    */
   inner(owner: unknown): void {
      const query = (owner as { query?: unknown } | undefined)?.query as
         | { structRef?: unknown; pipeline?: unknown }
         | undefined;
      if (query === undefined || this.isStored(owner)) return;
      if (this.innerJudged.has(owner)) return;
      this.innerJudged.add(owner);
      const base = this.baseOf(query);
      if (base === undefined) {
         this.unresolved = true;
         return;
      }
      this.pipeline(
         asArray(query.pipeline) as Stage[],
         { kind: "source", source: base, prefix: [], entry: false },
         { fromStage: 0, inner: true },
      );
   }

   /**
    * A condition, judged: each comparison inside it as {@link expr} judges
    * it, and then by the gate walk's rule ({@link conditionUse}), through
    * every computed field it names, as the gate walk follows them. When the
    * condition, or a field's expression it reaches, compares a string by
    * anything but equality (`length(c) > 3`, `lower(c) = 'x'`, `c ~ 'b%'`,
    * `amt > 1 and c = 'x'`, `lc = 'x'` where `lc is lower(c)`), every string
    * it reads is ordered, which only a binary collation answers as live.
    */
   private condition(e: unknown, scope: Scope, stage: Stage | undefined): void {
      this.expr(e, scope, "judge", stage);
      const reads = this.conditionReads(e, scope, stage, 0);
      if (reads.order)
         for (const src of reads.strings) this.consume(src, "order");
   }

   /**
    * The strings condition `e` reads, read in `scope`, each computed field
    * followed into its expression whatever its type; and whether `e`, or an
    * expression it reaches, compares one of them by anything but equality.
    */
   private conditionReads(
      e: unknown,
      scope: Scope,
      stage: Stage | undefined,
      depth: number,
   ): { strings: Src[]; order: boolean } {
      if (depth > 32 || this.tooDeep()) {
         this.unresolved = true;
         return { strings: [], order: false };
      }
      const strings: Src[] = [];
      let order = false;
      const follow = (x: unknown, at: Scope, in_: Stage | undefined) => {
         const inner = this.conditionReads(x, at, in_, depth + 1);
         strings.push(...inner.strings);
         order ||= inner.order;
      };
      for (const leaf of fieldLeaves(e)) {
         const src = this.expr(leaf, scope, "trace", stage);
         if (src.kind === "columns") {
            strings.push(src);
            // A string an expression computed from a column.
            if ([...src.cols.values()].some((c) => c.derived === true)) {
               order = true;
            }
         }
         const def = this.definitionOf(leaf, scope, stage);
         if (def !== undefined) follow(def.e, def.scope, def.stage);
      }
      if (strings.length === 0) return { strings, order: false };
      // Every leaf that reads a string column is a string, so none is "none".
      if (conditionUse(e, () => false) === "order") order = true;
      return { strings, order };
   }

   /**
    * The expression a field reference computes its value with, and the
    * scope it is read in: a computed field of a source (through joins), or a
    * stage output that is not a plain reference. Undefined for a column, a
    * plain reference, an output of a stage a stored result holds (its
    * table's column: {@link expr} reads its collation, a number none), or
    * what cannot be found (which {@link expr} reads as unresolved).
    */
   private definitionOf(
      leaf: unknown,
      scope: Scope,
      stage: Stage | undefined,
   ): { e: unknown; scope: Scope; stage: Stage | undefined } | undefined {
      const n = leaf as { node?: unknown; path?: unknown; name?: unknown };
      if (n.node === "outputField") {
         const qf =
            stage === undefined
               ? undefined
               : this.stageFields(stage).get(String(n.name));
         if (qf === undefined) return undefined;
         if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            return this.definitionOf(
               { node: "field", path: qf.path },
               scope,
               undefined,
            );
         }
         return qf.e === undefined ? undefined : { e: qf.e, scope, stage };
      }
      if (!Array.isArray(n.path) || n.path.length === 0) return undefined;
      const path = n.path as string[];
      if (scope.kind === "stage") {
         if (this.storedStages.has(scope.stage)) return undefined;
         const qf =
            path.length === 1
               ? this.stageFields(scope.stage).get(path[0])
               : undefined;
         if (qf === undefined) return undefined;
         if (qf.type === "fieldref" && Array.isArray(qf.path)) {
            return this.definitionOf(
               { node: "field", path: qf.path },
               scope.input,
               undefined,
            );
         }
         return qf.e === undefined
            ? undefined
            : { e: qf.e, scope: scope.input, stage: scope.stage };
      }
      let owner = scope.source;
      const prefix = [...scope.prefix];
      for (const name of path.slice(0, -1)) {
         const j = this.fieldsOf(owner).get(name);
         if (j === undefined || j.join === undefined) return undefined;
         owner = j;
         prefix.push(name);
      }
      const f = this.fieldsOf(owner).get(path[path.length - 1]);
      if (f?.e === undefined) return undefined;
      return {
         e: f.e,
         scope: { kind: "source", source: owner, prefix, entry: scope.entry },
         stage: undefined,
      };
   }

   /** The children of an expression node, every one. */
   private children(e: Record<string, unknown>): unknown[] {
      const out: unknown[] = [];
      if (e.e !== undefined) out.push(e.e);
      const kids = e.kids;
      if (kids !== null && typeof kids === "object") {
         for (const v of Object.values(kids)) {
            if (Array.isArray(v)) out.push(...v);
            else out.push(v);
         }
      }
      return out;
   }

   /**
    * An expression read in `scope`: the collation of its value, derived
    * bottom-up as Postgres derives it. Judged, each comparison, ordering
    * and grouping inside it is recorded as its operands' collation needs;
    * traced (computed before the table is read), only the collation is
    * derived.
    */
   expr(
      e: unknown,
      scope: Scope,
      mode: Mode,
      stage: Stage | undefined,
      depth = 0,
   ): Src {
      if (depth > 64 || this.tooDeep()) {
         this.unresolved = true;
         return NONE;
      }
      if (e === null || typeof e !== "object" || Array.isArray(e)) return NONE;
      const n = e as Record<string, unknown> & { node?: unknown };
      switch (n.node) {
         case "field":
            if (Array.isArray(n.path)) {
               return this.field(scope, n.path as string[], mode);
            }
            this.unresolved = true;
            return NONE;
         case "outputField": {
            const qf =
               stage === undefined
                  ? undefined
                  : this.stageFields(stage).get(String(n.name));
            if (qf === undefined) {
               this.unresolved = true;
               return NONE;
            }
            return this.queryField(qf, scope, "trace", stage!);
         }
         // An array query reads its elements through a pipeline this walk
         // does not follow, so what it compares is unknown.
         case "arrayQuery":
         case "compositeField":
         case "error":
         case "spread":
         case "source-reference":
            this.unresolved = true;
            return NONE;
         case "stringLiteral":
         case "given":
            return DEFAULT;
         case "numberLiteral":
         case "regexpLiteral":
         case "filterLiteral":
         case "dateLiteral":
         case "timestampLiteral":
         case "timestamptzLiteral":
         case "true":
         case "false":
         case "null":
         case "now":
         case "parameter":
         case "function_parameter":
         case "aggregate_order_by":
         case "aggregate_limit":
         case "":
            return NONE;
      }
      // A value an operation makes from a column is no longer that column.
      return derived(this.operation(n, scope, mode, stage, depth));
   }

   /** A node with operands: what it does with them, and its value's collation. */
   private operation(
      n: Record<string, unknown>,
      scope: Scope,
      mode: Mode,
      stage: Stage | undefined,
      depth: number,
   ): Src {
      const sub = (x: unknown) => this.expr(x, scope, mode, stage, depth + 1);
      const need = (src: Src, u: Use) => {
         if (mode === "judge") this.consume(src, u);
      };
      const kids = (n.kids ?? {}) as Record<string, unknown>;
      const node = typeof n.node === "string" ? n.node : "";
      switch (node) {
         case "aggregate": {
            // An aggregate over a joined source (`fc.count()`, which reads
            // none of its fields) still counts the rows its joins match:
            // each join on its path is judged as a field read through it is.
            if (mode === "judge") this.joinsAlong(scope, n.structPath);
            const src = sub(n.e);
            if (n.function === "min" || n.function === "max") {
               need(src, "order");
               return src;
            }
            if (n.function === "distinct") need(src, "group");
            return NONE;
         }
         case "in":
            need(
               combine([sub(kids.e), ...asArray(kids.oneOf).map(sub)]),
               "group",
            );
            return NONE;
         case "inGiven":
            need(sub(n.e), "group");
            return NONE;
         case "regexpMatch":
            need(sub(kids.expr), "group");
            sub(kids.regex);
            return NONE;
         case "filterMatch":
            need(sub(kids.expr), "group");
            return NONE;
         case "filteredExpr":
            // Its filter is the query-filter check's (`gate_reads.ts`).
            return sub(kids.e);
         case "case": {
            if (kids.caseValue !== undefined) {
               need(
                  combine([
                     sub(kids.caseValue),
                     ...asArray(kids.caseWhen).map(sub),
                  ]),
                  "group",
               );
            } else if (mode === "judge") {
               // A `when:` is a condition of its own, not the value's.
               for (const w of asArray(kids.caseWhen)) sub(w);
            }
            return combine([
               ...asArray(kids.caseThen).map(sub),
               sub(kids.caseElse),
            ]);
         }
         case "cast": {
            const src = sub(n.e);
            if (!castMakesString(n)) return NONE;
            // A string cast from a string keeps its collation; one cast from
            // anything else has the default.
            return src.kind === "columns" ? src : DEFAULT;
         }
         case "function_call":
            return this.functionCall(n, scope, mode, stage, depth);
         case "genericSQLExpr": {
            // Raw SQL: what it does with its arguments is not read. Raw SQL
            // that interpolates no field may still name a column in its
            // text, which no read can follow.
            if (asArray(kids.args).length === 0) {
               this.unresolved = true;
               return NONE;
            }
            const args = asArray(kids.args).map(sub);
            for (const a of args) need(a, "order");
            const src = combine(args);
            return src.kind === "columns" ? src : DEFAULT;
         }
      }
      if (RANGE_OPERATORS.has(node)) {
         need(combine(this.children(n).map(sub)), "order");
         return NONE;
      }
      if (EQUALITY_OPERATORS.has(node)) {
         need(combine(this.children(n).map(sub)), "group");
         return NONE;
      }
      const operands = this.children(n).map(sub);
      // Logic, arithmetic, time arithmetic: not a string. `()`,
      // `coalesce`, an ungrouping, anything else: its operands' collation.
      return NON_STRING_NODES.has(node) ? NONE : combine(operands);
   }

   /** A function call: scalar, aggregate or window. */
   private functionCall(
      n: Record<string, unknown>,
      scope: Scope,
      mode: Mode,
      stage: Stage | undefined,
      depth: number,
   ): Src {
      const sub = (x: unknown) => this.expr(x, scope, mode, stage, depth + 1);
      const need = (src: Src, u: Use) => {
         if (mode === "judge") this.consume(src, u);
      };
      const kids = (n.kids ?? {}) as { args?: unknown; orderBy?: unknown };
      const name = String(n.name ?? "").toLowerCase();
      for (const o of asArray(kids.orderBy)) {
         need(sub((o as { e?: unknown }).e), "order");
      }
      for (const p of asArray(n.partitionBy)) {
         const qf =
            stage === undefined
               ? undefined
               : this.stageFields(stage).get(String(p));
         if (qf === undefined) this.unresolved = true;
         else need(this.queryField(qf, scope, "trace", stage!), "group");
      }
      const args = combine(asArray(kids.args).map(sub));
      if (ORDERING_FUNCTIONS.has(name)) need(args, "order");
      else if (EQUALITY_FUNCTIONS.has(name)) need(args, "group");
      else if (COLLATION_FREE_FUNCTIONS.has(name)) return NONE;
      else if (isAggregateExpression(n.expressionType)) {
         if (name.includes("distinct")) need(args, "group");
         else if (!UNORDERED_AGGREGATES.has(name)) need(args, "order");
      }
      const returned = (
         n.overload as { returnType?: { type?: unknown } } | undefined
      )?.returnType?.type;
      if (returned === "string") {
         // A string made from strings has their collation; from none, the
         // default.
         return args.kind === "columns" ? args : DEFAULT;
      }
      if (
         typeof returned === "string" &&
         returned !== "generic" &&
         returned !== "any"
      ) {
         return NONE;
      }
      // A generic return (`greatest`, `nullif`, a window's `lag`) is its
      // arguments' value.
      return args;
   }
}
