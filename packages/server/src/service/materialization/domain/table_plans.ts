// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the planner decides for each stored table: `TablePlan`, one per
 * planned table with its kind fixed at plan, and, as plain data the build and
 * the serving legs both read, a `#(materialize)` source's plan (its stored
 * columns, read-time terms, pair layout and the bases its served copy keeps),
 * a persisted view's and a persisted named query's, a `#(rollup)`
 * rollup's and a table's classified gate, with the one reader of the
 * `sourceID` that keys each of them.
 *
 * Planned in `plan/` (`build_file_generator.ts`, `persisted_view.ts`,
 * `rollup_plan.ts`); read by the run's builds, the bind, the served copy and
 * the rollup, view and query legs, and the read-text writers
 * (`text/read_text.ts`).
 *
 * Pure.
 */

import { contractKeyName } from "./column_contract";
import type { StringReads } from "./string_reads";
import type { UpstreamColumn } from "./upstream_schemas";
import type { TableKind as StoredTableKind } from "./vocabulary";
import type { BuildTarget, PersistSource } from "@malloydata/malloy";
import type {
   GivenReadTerm,
   MaterializeReadTimeTerm,
   TermUse,
} from "./read_time_terms";
import type { AggregateLeaf, MeasureExpr, RollupPlan } from "./rollup_measures";

/** A stored column's name and type, in DuckDB's spelling (`DESCRIBE`'s). */
export interface StoredColumn {
   name: string;
   type: string;
}

/** A zero-based Malloy range, as a compiled source's `location.range` carries. */
export interface KeptRange {
   start: { line: number; character: number };
   end: { line: number; character: number };
}

/** One ancestor on the kept walk, as the compiled model places it. */
export interface KeptAncestor {
   sourceID: string;
   /** Its declaration's range in the file (`<name> is <definition>`). */
   range: KeptRange;
   /**
    * Renames of it declared in the file (`b2 is base`, and renames of those).
    * The base edge reads an extension of one as an extension of the ancestor
    * itself (a rename adds nothing, so the two are alike and the edge takes
    * the one the other is built from), so the text may name one of these
    * where the walk names the ancestor.
    */
   aliases?: KeptAlias[];
}

/** A plain rename on the kept walk ({@link KeptAncestor.aliases}). */
export interface KeptAlias {
   sourceID: string;
   range: KeptRange;
}

/**
 * `<name>@<url>` split, or undefined for any other shape. Anchored on the
 * URL's scheme, so a `@` in the name or in the URL's path (`/x/@scope/pkg/`)
 * splits where the URL starts, and a name may hold any character, a newline
 * among them.
 */
export function splitSourceID(
   sourceID: string,
): { name: string; url: string } | undefined {
   const match = /^([\s\S]+)@([a-z][a-z0-9+.-]*:[\s\S]*)$/i.exec(sourceID);
   return match ? { name: match[1], url: match[2] } : undefined;
}

/** Appended to a declaring file's URL to name its persisted-view companion. */
export const PERSISTED_VIEW_COMPANION_SUFFIX = ".persist-view.malloy";

/**
 * Whether `sourceID` is declared in a persisted-view companion: a persisted
 * view's or named query's generated build source.
 */
export function isPersistedResultSourceID(sourceID: string): boolean {
   return (
      splitSourceID(sourceID)?.url.endsWith(PERSISTED_VIEW_COMPANION_SUFFIX) ??
      false
   );
}

/**
 * Whether `sourceID` is a persisted named query's generated build source
 * (`<query>__query`), not a persisted view's: how it is reported, and its
 * table's readable name, which reads as the query (`sourceLabel`).
 */
export function isPersistedQuerySourceID(sourceID: string): boolean {
   return (
      isPersistedResultSourceID(sourceID) &&
      (splitSourceID(sourceID)?.name.endsWith("__query") ?? false)
   );
}

/** One `#@ persist` view, as planned. */
export interface PersistedViewPlan {
   /** Tells a view's plan from a named query's (`kind: "query"`). */
   kind?: "view";
   /** The declaring source's `sourceID` (`<name>@<declaring file URL>`). */
   sourceID: string;
   /** The source's name in its declaring file. */
   sourceName: string;
   /** The view's name on the source. */
   viewName: string;
   /** The generated build source's name, inside the companion. */
   buildSourceName: string;
   /** The generated build source's `sourceID`, as the companion compiles it. */
   buildSourceID: string;
   /** The author's `#@` lines on the view, verbatim, trimmed. */
   persistLines: string[];
   /** The `storage=` destination, when the view declares one. */
   storage?: string;
   /** The declaring file's URL. */
   declaringURL: string;
}

/** One `#@ persist` named query, as planned. */
export interface PersistedQueryPlan {
   kind: "query";
   /** The query's name in its declaring file. */
   queryName: string;
   /**
    * The run target's `sourceID` (`<name>@<declaring file URL>`), when the
    * query runs a source declared by name in its own file; absent for a run
    * target written inline (`query: q is duckdb.table('t') -> { … }`).
    */
   sourceID?: string;
   /** The run target's name, beside {@link sourceID}. */
   sourceName?: string;
   /**
    * For a run target imported from another file (which compiles into the
    * query whole, as an inline one does): the name the model gives it.
    */
   importedSource?: string;
   /** The generated build source's name, inside the companion. */
   buildSourceName: string;
   /** The generated build source's `sourceID`, as the companion compiles it. */
   buildSourceID: string;
   /** The author's `#@` lines on the query, verbatim, trimmed. */
   persistLines: string[];
   /** The `storage=` destination, when the query declares one. */
   storage?: string;
   /** The declaring file's URL. */
   declaringURL: string;
}

/** One join past the first of an inlined path of join_manys. */
interface MaterializePairHop {
   /** The join's name on the previous hop's joined source. */
   join: string;
   /** This hop's joined source's primary key, as that source names it. */
   key: string;
   /** This hop's joined source's declaration. */
   sourceID: string;
   /**
    * The row flag of the level above this hop ({@link pairLevelRowColumn}):
    * one row per distinct row down to the previous hop.
    */
   rowColumn: string;
}

/** How a pair table (an inlined join_many) is laid out. */
export interface MaterializePair {
   /** The inlined join_many's name on the materialized source. */
   join: string;
   /** The source's primary key, a stored column: one parent per value. */
   parentKey: string;
   /** The joined source's primary key, as the joined source names it. */
   childKey: string;
   /** The joined source's declaration, whose text the served copy re-roots. */
   childSourceID: string;
   /** The parent-row flag's column ({@link PAIR_PARENT_ROW}). */
   parentRowColumn: string;
   /**
    * For a path of join_manys (`inline=["items.options"]`): the joins past the
    * first, in order. Absent: one hop.
    */
   hops?: MaterializePairHop[];
   /**
    * For an incremental pair table: its watermark column
    * ({@link PAIR_WATERMARK}) and the stored columns it is the greatest of,
    * at least one of the source's own and one of the joined source's.
    */
   watermark?: { column: string; parts: string[] };
   /**
    * For a path of more than one hop: the levels between the source and the
    * leaf (1 for the path's first join) each of whose rows has exactly one
    * row of every level above it, so its row flag marks one row per row of
    * that level whichever parent it is read under. Proven from the joins and
    * the build's key check ({@link pairKeyChecks}): each join down to the
    * level is keyed on its parent level's primary key, which the build checks
    * unique and never null, so a row meets at most one parent row. A middle
    * level's aggregate beside a deeper level is served only at these levels
    * (see `governance/ir/pair_flat_query.ts`). Absent: none.
    */
   oneParentLevels?: number[];
}

/**
 * A pair table that stores more than one inlined path: one block of rows per
 * path, each block the rows of that path's own pair table, marked by
 * {@link PAIR_LANE_COLUMN}. Every block stores every column, the other
 * blocks' as typed nulls, and every level flag down to the deepest path.
 */
export interface MaterializePairBlocks {
   /** The blocks, by block number; the first is the plan's `pair`. */
   blocks: MaterializePair[];
   /** The block-number column ({@link PAIR_LANE_COLUMN}). */
   laneColumn: string;
   /** The connection the build's SQL source runs on: the source's own. */
   connection: string;
   /**
    * Each joined column's Malloy type, for the other blocks' typed nulls
    * (see {@link typedNull}).
    */
   columnTypes: Record<string, string>;
   /** The number of level flags every block writes: the deepest path's depth. */
   levels: number;
   /**
    * For an incremental table: its watermark ({@link PAIR_WATERMARK}), per
    * parent the greatest of `parts` over the parent's rows in every block,
    * so a range selects a parent's rows in all of them or none.
    */
   watermark?: { column: string; parts: string[] };
}

/** One stored column of a materialized source. */
export interface MaterializeColumn {
   /** The dimension's name on the author's source. */
   dimension: string;
   /** The column the build stores it as: the dimension's own name. */
   column: string;
   /**
    * Whether the source computes it (the served copy drops its definition so
    * the stored column stands in) or reads it from its table.
    */
   computed: boolean;
   /**
    * The access modifier the author's source gives the field, when it is not
    * public. The build reads a copy of the source with its own access
    * modifiers lifted so it can select the field (see
    * {@link buildCopyText}); the served copy keeps the modifier, so a caller
    * still cannot select it.
    */
   access?: "private" | "internal";
   /**
    * For a stored computed dimension of the source's own: the probe compiler
    * found its value the same in every query time zone, so a query that
    * sets a `timezone:` reads it from the table. Absent: unknown, and such a
    * query is answered live.
    */
   zoneFree?: true;
   /**
    * For a column of an inlined join's joined source: the join's name, with
    * {@link dimension} the joined source's field. The served copy declares
    * these under the join's name, in place of the join.
    */
   join?: string;
   /**
    * For a column of a joined source two or more joins down an inlined path
    * of join_manys: the joins from the source to it, {@link join} first
    * (`["items", "options"]`), with {@link dimension} its field. Absent for
    * the path's first join's columns.
    */
   path?: string[];
}

/** The uniqueness check for one inlined join_one, run before each build. */
export interface InlineUniquenessCheck {
   /** The join's name on the materialized source. */
   join: string;
   /**
    * The joined source's columns the join is keyed on, distinct, in the
    * order its condition names them: one for a single key, several for an
    * inlined join_one keyed by a conjunction of equalities. A pair table's
    * checks always carry one ({@link singleKeyColumn}).
    */
   keyColumns: readonly string[];
   /**
    * An inlined join_one's string key columns, each as the two tables'
    * columns the join compares (paths as the sources declare them): a build
    * reads both columns' collations and fails unless they are one, since
    * the check groups the joined column under its own collation and the
    * join's `=` under the one both sides resolve to. Absent when no key
    * column is a string.
    */
   collationKeys?: readonly InlineCollationKey[];
   /** The generated query's name in the build companion. */
   queryName: string;
   /** The joined source's declaration, which the check groups. */
   joinedSourceID: string;
   /** The connection the check runs on: the joined source's. */
   connectionName?: string;
   /**
    * The check's SQL, compiled with the companion (never run at plan time).
    * Any row it returns is a key the joined source holds twice.
    */
   sql?: string;
   /**
    * Set on a pair table's key check: the level of the path whose key it
    * checks, 0 for the source's own. Such a check also fails on a null key,
    * since a level's row flag marks one row per distinct key, where live
    * counts each row
    * ({@link pairKeyChecks}). `join` is then the path down to that level
    * (empty for the source).
    */
   pairLevel?: number;
   /**
    * Set on a pair table's leaf key check ({@link pairKeyChecks}): it never
    * fails the build. Every build runs it once the table is written and
    * records what it found in the table's contract (`leaf:<join path>.<key>`,
    * read back as {@link joinedSourceID}'s); the served copy re-declares a
    * count through the path over the leaf's key only where that check passed.
    */
   recordOnly?: true;
}

/**
 * One string key column of an inlined join_one, as a build proves its two
 * sides compare under one collation. `instance` (DuckDB, whose column
 * collations are not readable): every string in the instance compares
 * bytes, since it sets no `default_collation` and no definition it holds
 * names a `COLLATE` (the sources' own SQL names none, checked at plan).
 * `column` (Postgres, BigQuery): the two tables' columns, whose
 * collations are read from their catalogs and must be one.
 */
export type InlineCollationKey =
   | { column: string; scope: "instance" }
   | {
        /** The joined column the key names (`j.<column>`). */
        column: string;
        scope: "column";
        joinedTable: string;
        joinedColumn: string;
        /** The materialized source's own table and column. */
        joiningTable: string;
        joiningColumn: string;
     };

/**
 * The one key column of a check that has one:a pair table's level or leaf
 * check, whose key is a declared primary key. Throws for a key of several
 * columns, so no reader that needs one column quietly takes the first.
 */
export function singleKeyColumn(check: InlineUniquenessCheck): string {
   if (check.keyColumns.length !== 1) {
      throw new Error(
         `the check ${check.queryName} has ${check.keyColumns.length} key columns, not one`,
      );
   }
   return check.keyColumns[0];
}

/** What a caller sets that a left-out dimension's value depends on. */
export type CallerInput = "given" | "current_time" | "time_zone";

/**
 * A dimension of a materialized source left out of its build because its
 * value depends on the caller: the served copy computes it at read.
 */
export interface LeftOutDimension {
   dimension: string;
   reads: CallerInput[];
}

/** A given a read-time term reads, and the file that declares it. */
export interface MaterializeGivenDeclaration {
   name: string;
   url: string;
   /**
    * The path the generated file imports it from, relative to the companion;
    * set by the caller that knows the package layout. Absent: the author's
    * model, which declares it.
    */
   from?: string;
}

/** What the generator writes for one `#(materialize)` source. */
export interface MaterializePlan {
   /** The author's source name in this model. */
   sourceName: string;
   /**
    * Why the source cannot be built: it inherits a dimension named like
    * another stored column but for case, which its table cannot hold
    * (`caseFoldedInheritedDecline`). Settled once every later stage has had
    * its say: a source still planned then fails the publish
    * (`caseFoldClashFindings`); one refused for another reason is answered
    * live, as before.
    */
   caseFoldClash?: string;
   /** The source's identity (the keying rule): its `sourceID`. */
   sourceID: string;
   /** The generated build source's name. */
   buildSourceName: string;
   /** The stored columns, in the source's field order. */
   columns: MaterializeColumn[];
   /**
    * The build source's compiled output, each column in DuckDB's type
    * spelling (`storedColumnsOfOutput`), read off the compiled companion.
    * A database table's schema is not captured at build, so its serve
    * binding declares these. Absent before the companion compiles.
    */
   storedColumns?: StoredColumn[];
   /**
    * The `#@ persist` keys carried from the declaration, by key path: `name`,
    * or `freshness.window` for a property of a carried group.
    */
   persist: Record<string, string>;
   /**
    * The source's read-time `where:` terms: the ones the served copy applies
    * again over the stored table at every read. Absent when it has none.
    */
   readTimeTerms?: MaterializeReadTimeTerm[];
   /**
    * The declaration's range in its declaring file, when it has given terms
    * or hidden columns: where its build copy takes the terms out and lifts
    * its own access modifiers.
    */
   declaration?: TermUse;
   /** The givens its given-reading terms read, for the generated file to import. */
   givenDeclarations?: MaterializeGivenDeclaration[];
   /** The joins the declaration inlines (`inline=[…]`). */
   inline?: string[];
   /**
    * The computed dimensions left out of the build because each depends on
    * the caller, in field order. Absent when none is.
    */
   leftOut?: LeftOutDimension[];
   /**
    * The probe compiler found the source's rows the same in every query time
    * zone: its `where:` terms and base relation compile to the same SQL
    * at every probe zone. Absent: a `where:` against a timestamp literal,
    * which compiles in the query's zone (or a base the probe could not
    * clear), filtered the table's rows in the build's zone, so a query that
    * sets a `timezone:` over it is answered live.
    */
   zoneFreeRows?: true;
   /** One uniqueness check per inlined join_one. */
   uniquenessChecks?: InlineUniquenessCheck[];
   /**
    * For an inlined join_many: the pair table's layout; for a table
    * that stores more than one inlined path, its first block's.
    */
   pair?: MaterializePair;
   /** For a pair table that stores more than one inlined path: its blocks. */
   pairBlocks?: MaterializePairBlocks;
   /**
    * Why a pair table's `refresh="incremental"` is not honoured, when it is
    * not: the plan carries no incremental key, so the table is rebuilt in
    * full on every refresh, and the package warns
    * ({@link MATERIALIZE_PAIR_FULL_REFRESH_CODE}).
    */
   pairFullRefresh?: string;
   /**
    * The table takes Publisher's readable default name because the
    * declaration has no `name=`, which the refusal of a colliding table name says (see
    * `refuseCollidingMaterialize`).
    */
   nameDefaulted?: true;
   /**
    * For an extension table: the materialized parent whose build source
    * this source's build reads, so its table is computed from the parent's.
    * Absent: the source extends no materialized parent (an extension whose
    * parent's table it cannot build over is refused at plan, never built
    * over the raw chain).
    */
   buildsOver?: MaterializeParent;
}

/**
 * How an extension table's build reads its parent's table, decided at plan
 * ({@link chainVerdict} in plan/materialize_plan.ts) and read by the build,
 * which never re-derives it.
 */
export interface ChainMode {
   /**
    * Where the parent's table is, seen from the extension's build:
    *  - `same`: one tier (both database, or both one `storage=` destination);
    *  - `storage_over_database`: a `storage=` extension of a database parent,
    *    whose warehouse build reads the parent's table and is copied in;
    *  - `across_destinations`: a `storage=` extension of a parent in another
    *    destination, attached read-only in the extension's build session.
    */
   tier: "same" | "storage_over_database" | "across_destinations";
   /**
    * With `across_destinations`: the `storage=` destination the parent's
    * table is in, which the build attaches read-only beside its own.
    */
   parentDestination?: string;
   /**
    * Set when the parent is a pair table (an inlined join_many, or several
    * inlined paths): the build re-roots the parent on its join put back
    * (text/pair_reroot.ts), so the extension reads one row per parent. The
    * re-root counts each level by its key, so the build relies on the leaf
    * checks `leafKeys` names (`ColumnContract.keys`, as
    * `pairLeafContractKeys` writes them) having passed on the parent's
    * table: judged at plan from the parent's bound contract when there is
    * one, else at build (run/pair_leaf_gate.ts, `schema_incompatible`).
    */
   pair?: { leafKeys: string[] };
   /**
    * Set when the parent's build leaves terms out (a current-time `where:`
    * holding an upper bound): its re-root in the extension's build leaves
    * those in its declaration out too, each found by its verbatim text and
    * where the compiler says it reads, so the extension's table holds every
    * window's rows, as the parent's does. The served copy applies each
    * again at read, from its parts.
    */
   leftOutParentTerms?: { code: string; at: TermUse[] }[];
   /**
    * For an incremental extension: how its refresh follows its parent's
    * table (see `chainIncremental`). Absent for a full extension, which the
    * run rebuilds whenever its parent's table moves.
    *  - `delta`: its delta reads the parent's table, from no later than the
    *    parent's own delta start in the run, and a time watermark's range
    *    ends no later than the parent's coverage;
    *  - `reseed_on_parent_change`: both incremental on different
    *    watermarks: rebuilt in full whenever the parent's table changed.
    */
   incremental?: {
      coordinate: "delta" | "reseed_on_parent_change";
      /** The parent's watermark, when the parent is incremental. */
      parentWatermark?: string;
      /** The parent's `merge_key=`, when the parent declares one. */
      parentMergeKey?: string;
   };
}

/**
 * The stored source an extension table is built over, as the chain rules
 * read it: whichever leg planned its table. A `#(materialize)` parent and a
 * `#@ persist` parent both give one, so the tier, incremental and term rules
 * (`chainVerdict`) never read a whole plan of either kind.
 */
export interface StoredParent {
   /** The parent's identity: its `sourceID` (the keying rule). */
   sourceID: string;
   /** The parent's name in its declaring file; display only. */
   sourceName: string;
   /** The storage destination its table is in; absent on the database tier. */
   storage?: string;
   /**
    * Its stored columns, each by the dimension it stores and the column it
    * stores it as, and whether the source computes it. A joined source's
    * column names its join.
    */
   columns: Pick<
      MaterializeColumn,
      "dimension" | "column" | "computed" | "join"
   >[];
   /**
    * Its incremental declaration, when its table is refreshed incrementally:
    * the watermark and merge key it declares, each when it does.
    */
   incremental?: { watermark?: string; mergeKey?: string };
   /**
    * The `where:` terms whose rows depend on the caller's given, by their
    * text: an extension of such a parent cannot share one table. None for
    * a `#@ persist` parent, whose query is built whole.
    */
   givenTerms: string[];
   /**
    * The current-time terms its build leaves out, which the extension's
    * re-root of it leaves out too. None for a `#@ persist` parent, whose
    * query is built whole.
    */
   leftOutTerms: { code: string; at: TermUse[] }[];
   /**
    * For a pair table (an inlined join_many, or several inlined paths): the
    * contract keys of the leaf checks a build over it relies on. Absent for
    * any other table, and always for a `#@ persist` parent.
    */
   pair?: { leafKeys: string[] };
}

/**
 * A `#@ persist` parent as a stored chain re-roots it: the name its stored
 * table is declared under in the extension's destination build, and the
 * columns its table holds, which are its query's output. Its `extend`
 * blocks compute their fields at read, so none of its columns is computed.
 */
export interface PersistRerootParent {
   buildSourceName: string;
   columns: MaterializeColumn[];
   /** Each column's Malloy type, as the parent's source declares it. */
   columnTypes: { name: string; type: string }[];
}

/** The parent a re-root reads: a `#(materialize)` plan, or a `#@ persist` parent. */
export type RerootParent = MaterializePlan | PersistRerootParent;

/** The `#(materialize)` plan `parent` is, or undefined for a `#@ persist` parent. */
export function materializeParentPlan(
   parent: RerootParent,
): MaterializePlan | undefined {
   return "persist" in parent ? parent : undefined;
}

/** The parent an extension table builds over. */
export interface MaterializeParent {
   /** The parent's identity: its `sourceID` (the keying rule). */
   sourceID: string;
   /** The parent's name in its declaring file; display only. */
   sourceName: string;
   /** The parent's declaration in that file, which the build copy re-roots. */
   declaration: TermUse;
   /** How the build reads the parent's table, decided at plan. */
   mode: ChainMode;
   /**
    * The declarations from just below the parent to the extension's own,
    * root first, each an `extend` or a rename of the one before, in the
    * parent's file, a file between or the extension's: what a `storage=`
    * build carries over the parent's stored table.
    */
   path: TermUse[];
   /**
    * For a `storage=` pair, set with the build copy: the text the extension's
    * build compiles in its destination over the parent's stored table
    * ({@link extensionOverStoredModel}). Absent until the build copy is
    * written; absent for a database pair, whose build reads the parent's
    * build source in its own warehouse.
    */
   overStored?: StoredChain;
   /**
    * Set when the parent is a `#@ persist` source, which the persist leg
    * plans: how its table is re-rooted in the extension's `storage=` build
    * (`overStored`). No build copy is written for such an extension: a
    * build in the parent's warehouse reads the parent's table through
    * Malloy's build manifest, as any build over a `#@ persist` source does.
    */
   persistParent?: PersistRerootParent;
   /**
    * Declarations of the same file, off the chain, that the build copy
    * replaces with an empty source over the parent's build source: each read
    * the parent's re-rooted declaration and did not compile over it, which
    * would fail this extension's build copy for another source's sake
    * (materialize_compile.ts, `compileContained`). Empty, so anything on the
    * chain that reads one fails to compile and the extension builds over the
    * raw chain instead: an omission never changes what the build reads.
    */
   omit?: TermUse[];
   /**
    * Set when the parent is declared in another file than the extension (an
    * `import`ed parent): the parent's model file, which plans it in a
    * companion of its own, and the generated file that declares its build
    * source there. The extension's build copy imports a copy of the
    * parent's file, the parent re-rooted on that build source, in place of
    * the file itself (materialize_compile.ts).
    */
   crossFile?: {
      /** The parent's model file, as an absolute path. */
      modelFile: string;
      /**
       * The URL of the generated file declaring the parent's build source.
       * Absent for a `#@ persist` parent (`persistParent`), which the
       * persist leg plans: no build copy imports a build source for it.
       */
      buildSourceURL?: string;
      /**
       * The model files the chain passes through between the extension's
       * file and the parent's, as absolute paths, the extension's side
       * first: each declares a source on the chain and none of them
       * `#(materialize)`. Absent when the extension's file imports the
       * parent's directly. Each one's build copy imports the next one's copy
       * in its place, so the chain reaches the re-rooted parent.
       */
      via?: string[];
   };
}

/**
 * What a `storage=` extension table's build compiles in its destination
 *: no source but the parent's stored table, so the build reads the
 * destination alone, never the warehouse.
 */
export interface StoredChain {
   /** The parent's generated build source, which the declarations re-root on. */
   parentBuildSourceName: string;
   /** The author file's `##!` flags, which its declarations may need. */
   flags: string[];
   /**
    * `source:` statements, root first: the parent re-rooted on
    * {@link parentBuildSourceName}, then each declaration on
    * {@link MaterializeParent.path}, as the extension's build copy writes them.
    */
   declarations: string;
}

/** One stored partial of a measure. */
interface RollupPartial {
   /** The stored column. */
   column: string;
   leaf: AggregateLeaf;
}

/** One measure a rollup serves. */
export interface RollupMeasure {
   name: string;
   partials: RollupPartial[];
   /** The measure re-stated over its merged partials. */
   merged: MeasureExpr;
   /**
    * Grain dimensions this measure's join-level `sum` or `count` merges across
    *: every grain dimension but the join's key. Its partial is the joined
    * rows' total within one group, and two groups that share a key hold the
    * same joined rows, so a query reads the measure from the rollup only when
    * each of these is grouped or fixed at every level that aggregates it.
    */
   fanOutDimensions: string[];
}

/**
 * One `#(rollup)` rollup: one base, one grain, one placement, one table.
 * A {@link RollupPlan} for the build plan's plumbing (its wire `preaggregate`
 * entry, eligibility and run instructions), with what the variant needs.
 */
/** One stored column of a rollup that holds a one-hop join path's value. */
export interface RollupPathColumn {
   /** The grain entry it stores: the path as written, or the dimension's name. */
   grain: string;
   /** The stored column. */
   column: string;
   /** The join of the base the path reads through. */
   join: string;
   /** The joined source's dimension. */
   field: string;
   /** The timeframe the joined dimension truncates to, restored on the record. */
   timeframe?: string;
   /**
    * The joined dimension carries annotations. The variant gives the
    * record's field the same ones before a query compiles; a query that
    * still returns it as a column without them (a view the variant compiled
    * before) is answered live.
    */
   annotated?: true;
}

export interface RollupVariantPlan extends RollupPlan {
   /**
    * Marks a rollup the rollup leg plans and serves: a `#(rollup)`
    * one, or a v1 `#@ preaggregate` line read as one.
    */
   variant: true;
   baseSourceID: string;
   /** The base's declared name (its name in its declaring file). */
   baseDeclaredName: string;
   /** The measures served, sorted by name. */
   rollupMeasures: RollupMeasure[];
   /**
    * Grain dimensions read through a join_many or join_cross: a query
    * reads the rollup only when each is fixed at every aggregating level.
    */
   fanOutDimensions: string[];
   /**
    * The stored columns that hold a one-hop join path's value, so the
    * variant declares the join's name as a record over them and a query that
    * writes the path (`account.region`) reads the rollup: a path grain
    * (`grain=["account.region"]`, stored as `account__region`), and a grain
    * dimension whose compiled definition is exactly that path
    * (`region is account.region`). Absent: none.
    */
   pathColumns?: RollupPathColumn[];
   /**
    * Each join_one of the base the grain reads through, with the grain
    * entries that read it: a path grain (`account.region`) or a dimension
    * defined over the join, any expression (`upper(account.region)`). The
    * build joined it, so a key the data repeats repeated the rows its
    * partials summed; a query that reads none of the join's fields does not
    * join it live, so it is served only when it reads the join, or when the
    * build found the join's key unique (`grainJoinKeyChecks`). `uncovered`:
    * the build joins past this join for the grain (another join its
    * condition, its source's `where:` or the grain's field reads), which no
    * key check of this one join proves, so only a query that reads it is
    * served. Absent: none.
    */
   joinOneGrain?: { join: string; grain: string[]; uncovered?: true }[];
   /**
    * Whether the base declares a row-level gate (`#(access_filter)` or
    * `#(authorize)`): the join-to-rollup branch reads the rollup through a
    * join, where no gate is grafted, so it declines such a base.
    */
   baseGated: boolean;
   /**
    * Every gate of the base is its own (none inherited from a source it
    * extends, none through a join or a derivation): what the gate policy
    * keeps under own-gate keeping for a database rollup with the gated-sources
    * switch off.
    */
   baseGateOwn?: true;
   /**
    * Every gate of the base, own or inherited, is an `#(authorize)` lock whose
    * text reads only givens and literals: it admits or refuses the whole
    * query, so the gate policy keeps it on either tier (`lockOnly`).
    */
   baseGateLocksOnly?: true;
   /**
    * Grain dimensions the base declares `internal`, stored, and redeclared
    * `internal` on the variant, so no query selects one (a gate or a
    * re-applied `where:` reads it, as on live).
    */
   internalGrain: string[];
   /**
    * Grain dimensions `private` on the base, its own or declared by a source
    * it extends in its file ({@link liftedAncestors}): stored, read by the
    * build through its build copy's lift, and redeclared `private` on the
    * variant. Absent: none.
    */
   privateGrain?: string[];
   /**
    * For a private grain dimension a source the base extends declares: the
    * statements of the sources it extends, down to that one, all in the
    * base's file, whose access modifiers its build copy lifts as well, so
    * the build can read it. Absent: none.
    */
   liftedAncestors?: TermUse[];
   /**
    * The base's own given-reading `where:` terms, each over grain dimensions
    * only: left out of the build (replaced by `true` in its build copy), so
    * the table holds every caller's groups, and written again on the variant,
    * where each caller's givens bind them, as live applies them. Absent: none.
    */
   readTimeTerms?: GivenReadTerm[];
   /** Where the base is declared: what its build copy's edits are against. */
   declaration?: TermUse;
   /**
    * The uniqueness check of the grain's one dimension:
    * set when the grain is one dimension of the base and the companion
    * compiled the check, for a database and a `storage=` rollup alike. A run builds it only
    * when a join_one in the package is keyed on that dimension (see
    * {@link joinOneKeysOf}); the join-to-rollup branch reads its outcome.
    */
   keyCheck?: RollupKeyCheck;
   /**
    * The primary key checks of the query sources that read this rollup through
    * a join read as a join_many (see {@link readsAsJoinMany}): set at plan time
    * for each such source the package declares (see {@link parentKeyNeedsOf}),
    * and run by the rollup's build. The join-to-rollup branch reads their
    * outcome: a rollup row is met by every parent row that shares its key, so
    * the leg answers as live does only when the query source's key is unique
    * and never NULL.
    */
   parentKeyChecks?: ParentKeyCheck[];
   /**
    * The key checks of the join_ones the grain reads ({@link joinOneGrain}),
    * one per join keyed on one column of a declared source: set on a run's
    * plan and run by the rollup's build. A query that reads none of a join's
    * fields is served only when its check found the key unique for the
    * table it reads; otherwise it answers live, as `joinOneGrain` says.
    */
   grainJoinKeyChecks?: GrainJoinKeyCheck[];
}

/**
 * The key check of a join_one a rollup's grain reads: whether the joined
 * source, as a query of it by name reads it (its own `where:` included),
 * holds a non-NULL value of the join's key column on more than one row. The
 * SQL is compiled from the author's model and returns one row when a value
 * repeats. A NULL key meets no base row, so its repeats do not count.
 */
export interface GrainJoinKeyCheck {
   /** The join's name on the rollup's base. */
   join: string;
   /** The joined source. */
   sourceID: string;
   /** The joined source's column the join is keyed on. */
   keyColumn: string;
   /** The connection the joined source reads; the check runs only on it. */
   connectionName: string | undefined;
   sql: string;
}

/**
 * A query source's primary key check: whether a source that reads a rollup
 * through a join read as a join_many holds a value of its declared
 * `primary_key` more than once, or a NULL. The SQL is compiled from the
 * author's model, over the source's rows as a query reads them, and returns
 * one row when the key repeats or is NULL.
 */
export interface ParentKeyCheck {
   /** The query source whose key is checked. */
   sourceID: string;
   keyColumn: string;
   /** The connection the query source reads; the check runs only on it. */
   connectionName: string | undefined;
   sql: string;
}

/**
 * A rollup's key check: whether its base holds a value of its one grain
 * dimension (a join_one's key) on more than one row. The SQL is compiled from
 * the rollup companion, over the rows the rollup's build reads, and returns
 * one row when a non-NULL value repeats.
 */
export interface RollupKeyCheck {
   keyColumn: string;
   sql: string;
}

/**
 * Whether every gate on the entry point RESOLVED, not which route it was written
 * on. `"row_level"` is kept as the name so stored plans still read; an
 * `#(authorize)` lock lands there too, deliberately — this decides whether a
 * source may be BUILT, and `Model.queryEntryPointHasRowLevelGate` blocks routing
 * to frozen rows per request on ANY collected gate.
 */
export type PersistSourceGateClassification = "row_level" | "rejected";

/**
 * `classification`: whether the entry point's gates resolved to something
 * enforceable. `attributed`: `false` when `isAuthorizeAttributedToEntryPoint`
 * (`plan/materialization_eligibility.ts`) finds a note reachable only through a join —
 * checked independently because `collectEntryPointGates` does not trace joins,
 * so `classification` cannot see a join-carried gate. `inheritedRowFilter`:
 * an `#(access_filter)` the entry point reads from a source it derives from or
 * extends rather than declares itself. A table of it holds every caller's
 * rows, and the served copy, which re-roots the entry point and so replaces
 * the source that declares the gate, cannot graft it: every query is declined
 * and answered live, so such a table is never built. Absent reads false (a
 * plan recorded before it).
 */
export interface PersistSourceGateOutcome {
   classification: PersistSourceGateClassification;
   attributed: boolean;
   inheritedRowFilter?: boolean;
}

/**
 * What a planned table holds, fixed when it is planned and carried to the
 * build, its telemetry and the binding: never re-derived from which other
 * plan a source also has, nor from a name.
 */
type TableKind = Exclude<StoredTableKind, "query">;

/**
 * The mechanism that declared a stored table, in its annotation's words: the
 * `origin` the wire reports on a plan entry, a refusal record, a storage
 * binding and the path report. `persist` is `#@ persist` on a source,
 * `materialize` is `#(materialize)`, `view` and `query` are `#@ persist` on
 * a view or a named query, and `rollup` is a rollup (`#(rollup)`, or v1's
 * `#@ preaggregate`).
 */
export type TableOrigin = Exclude<StoredTableKind, "pair">;

/**
 * Whether an `origin` names a rollup: `rollup`, or `preaggregate`, the word
 * releases before this one wrote, which a host may still echo back on a
 * manifest entry it stored.
 */
export function isRollupOrigin(origin: string | null | undefined): boolean {
   return origin === "rollup" || origin === "preaggregate";
}

/** An `origin` as read off a plan or an entry: `preaggregate` read as `rollup`, absent as `persist`. */
export function originOf(
   origin: TableOrigin | "preaggregate" | null | undefined,
): TableOrigin {
   if (origin === "preaggregate") return "rollup";
   return origin ?? "persist";
}

/** A table's origin, from its kind and its sourceID (a view's or a query's). */
export function originOfTable(
   kind: TableKind | "query",
   sourceID: string,
): TableOrigin {
   switch (kind) {
      case "rollup":
         return "rollup";
      case "materialize":
      case "pair":
         return "materialize";
      case "query":
         return "query";
      case "view":
         return isPersistedQuerySourceID(sourceID) ? "query" : "view";
      default:
         return "persist";
   }
}

/** What every planned table carries, whatever its kind. */
interface TablePlanFacts {
   /** The planned source, as Malloy's persistence planner planned it. */
   source: PersistSource;
   /**
    * The build target the source maps onto, for a keyable source (an
    * unkeyable one has none). The addressing helpers address it without the
    * fallback lookup.
    */
   target?: BuildTarget;
   /**
    * The package-relative path of the declaring `.malloy` model. Only known
    * at plan: a sourceID embeds an absolute `file://` URL with no package
    * boundary.
    */
   modelPath?: string;
   /** The entry point's `#(authorize)` gate, classified where it compiled. */
   gate?: PersistSourceGateOutcome;
   /**
    * Each stored column that is a plain copy of one warehouse column, by its
    * stored name: a `.table()` source's own columns. A `storage=` build
    * records a destination double as gate-exact only over a binary64 one
    * (`deriveContract`). Held in memory with the plan, never on the wire.
    */
   columnOrigins?: ReadonlyMap<string, UpstreamColumn>;
   /**
    * The declared primary key a build checks for a repeated or NULL value
    * over this table, when it is stored in a destination and read beside a
    * `storage=` rollup through a join_many keyed on it (the join-to-rollup
    * leg in a destination). Absent: no such leg, so no check.
    */
   storedKeyCheck?: string;
   /**
    * A `storage=` table built over its upstreams' stored tables in its
    * destination (a chained source, a view or query there, a rollup over
    * its base's table): the strings that build compares, read at plan, which
    * each upstream's recorded contract must compare as live does
    * (`string_reads.ts`). A `refused` one is refused at plan; otherwise the
    * build judges them against the contracts of the tables it reads.
    */
   stringReads?: StringReads;
   /**
    * Why the plan found this table cannot be built over its upstreams'
    * tables, as it must be (a downstream is never built by recomputing its
    * upstreams from raw): it is refused at plan as `upstream_table_unusable`
    * with this as its message.
    */
   unusableUpstream?: string;
   /**
    * Set for an {@link unusableUpstream} judged from a pair-table parent's
    * bound contract, which is not refused at plan: a run refuses
    * the table with {@link unusableUpstream} before building anything,
    * unless it rebuilt the parent's table first, whose fresh contract the
    * build-time leaf gate judges instead (instructed_build.ts).
    */
   unusableUnlessParentRebuilt?: true;
}

/**
 * One table a run should build: its kind, the source that builds it and what
 * the planner decided for it. A `materialize` or `pair` table carries its
 * `#(materialize)` plan and a `rollup` its rollup; no other kind carries
 * either.
 *
 * Holds the planned Malloy source, so it stays on the thread that planned
 * it; what crosses the package-load worker is the plan's projection.
 */
export type TablePlan = TablePlanFacts &
   (
      | {
           kind: Extract<TableKind, "persist" | "view">;
           materialize?: undefined;
           rollup?: undefined;
           /**
            * A database persisted view or named query compiled over its
            * upstreams' stored tables (persisted_view_compile.ts), compiled
            * and proven to build the planned table at plan time
            * (over_stored_proof.ts): the plan's decision that it builds over
            * its upstreams' tables, which a run reads (instructed_build.ts).
            */
           overStoredBase?: OverStoredBase;
           /**
            * A `storage=` persisted view or named query over upstreams stored
            * in its own destination: the text it builds from there, each
            * upstream re-rooted on a stand-in of its table, compiled and
            * proven to build the planned table at plan time
            * (plan/storage_over_stored.ts). A run builds it from this text
            * over the upstreams' real tables, or not at all.
            */
           storedInDestination?: StoredInDestination;
        }
      | {
           kind: Extract<TableKind, "materialize" | "pair">;
           materialize: MaterializePlan;
           rollup?: undefined;
        }
      | {
           kind: Extract<TableKind, "rollup">;
           rollup: RollupPlan;
           materialize?: undefined;
           /**
            * The rollup as compiled over its base's stored table: set for a
            * database rollup over a database `#@ persist` or
            * `#(materialize)` base, compiled and proven to build the planned
            * table at plan time (rollup_compile.ts, over_stored_proof.ts). A
            * run builds from it only when its build manifest holds the
            * base's table (instructed_build.ts).
            */
           overStoredBase?: OverStoredBase;
           /**
            * For a `storage=` rollup over a base stored in the same
            * destination: the base, and the rollup's own generated build
            * file, which a run compiles there over the base re-rooted on its
            * table when its manifest holds that table (instructed_build.ts,
            * storage_build_strategy.ts).
            */
           storedBase?: {
              baseSourceID: string;
              /**
               * The planned source whose table the base reads, when the
               * base only inherits its `#@ persist` and so has no plan entry.
               */
              tableSourceID?: string;
              companion: { url: string; text: string };
           };
        }
   );

/**
 * A rollup compiled to build from its base's stored table (rollup_compile.ts).
 * Over a `#@ persist` base, `source` is the rollup at its planned address.
 * Over a `#(materialize)` base, the base is re-rooted on its generated build
 * source, so `source`'s SQL, and so its own address, differs from the plan's,
 * and `baseBuildSource` is that build source as the same compile holds it:
 * the table the rollup reads, which a run checks is the base's table.
 */
/**
 * The text a `storage=` view or named query builds from in its destination,
 * over its upstreams' stored tables there, as the plan proved it
 * (plan/storage_over_stored.ts). Plain data.
 */
export interface StoredInDestination {
   /** Every file the build compiles, by URL. */
   files: readonly (readonly [string, string])[];
   /** The generated build file, which declares {@link downstreamName}. */
   entry: string;
   downstreamName: string;
   /** The connection the re-rooted upstreams read the destination by. */
   connection: string;
   /** Where each re-rooted upstream's declaration lies in `files`. */
   rerootedSpans: readonly { url: string; start: number; end: number }[];
   /**
    * Each upstream it reads: its author sourceID, the virtual handle its
    * table is read by, and the stored columns the proof stood in for it.
    * A run builds only over a table whose recorded columns read as these.
    */
   upstreams: readonly {
      sourceID: string;
      handle: string;
      columns: readonly { name: string; type: string }[];
      /**
       * For a pair table (re-rooted with its join put back,
       * text/pair_reroot.ts): the contract keys of the leaf key checks the
       * build relies on, as {@link OverStoredBase.pairLeafKeys}. A run
       * refuses unless the upstream's table records each as passed.
       */
      pairLeafKeys?: readonly string[];
   }[];
}

export interface OverStoredBase {
   source: PersistSource;
   baseBuildSource?: PersistSource;
   /**
    * With `baseBuildSource`: the author's sourceID of the `#(materialize)`
    * source the compile re-roots on it, whose table the downstream reads
    * (the downstream's own base, or the one source it extends).
    */
   rerootedSourceID?: string;
   /**
    * The author's sourceIDs of the persisted upstreams whose tables the
    * compile reads (their own `#@ persist` kept, or the re-rooted
    * `#(materialize)` source): each must be planned and not refused, or
    * the downstream is refused at plan (build_plan.ts).
    */
   upstreamSourceIDs?: readonly string[];
   /**
    * With `rerootedSourceID` a pair table (an inlined join_many, re-rooted
    * with its join put back, pair_reroot.ts): the contract keys of the leaf
    * key checks the build relies on (`leaf:items.item_id`). A build refuses
    * unless the upstream's table records each as passed (unique and never
    * null), and never builds from raw instead.
    */
   pairLeafKeys?: readonly string[];
}

/**
 * A pair path's leaf: the join names from the source to it, its key, and its
 * source. The leaf key check's writer (the build's inline uniqueness checks) and
 * its readers ({@link pairLeafContractKeys}) both name the check from this.
 */
export function pairLeafPath(p: MaterializePair): {
   names: string[];
   keyColumn: string;
   sourceID: string;
} {
   const hops = p.hops ?? [];
   const last = hops[hops.length - 1];
   return {
      names: [p.join, ...hops.map((h) => h.join)],
      keyColumn: last?.key ?? p.childKey,
      sourceID: last?.sourceID ?? p.childSourceID,
   };
}

/**
 * The contract keys (`ColumnContract.keys`) of the leaf checks a build over
 * the pair table needs passed (unique and never null): one per path, as
 * `run/inline_uniqueness.ts` records them (`leaf:items.options.option_id`).
 */
export function pairLeafContractKeys(plan: MaterializePlan): string[] {
   return pairPathsOf(plan).map((p) => {
      const leaf = pairLeafPath(p);
      return contractKeyName("leaf", leaf.names.join("."), leaf.keyColumn);
   });
}

/**
 * The row flag of a level between the source and the leaf of a path of more
 * than one hop: `__child_row` for the path's first join, `__child_row_2` for
 * its second, and so on. True on one row per distinct row of that level (the
 * keys from the source down to it), a childless row's null-extended row
 * included; past a block's own last hop, true on every row.
 */
export function pairLevelRowColumn(level: number): string {
   return level === 1 ? "__child_row" : `__child_row_${level}`;
}

/**
 * The stored key column of each level of a pair's path, the source's first:
 * the source's primary key, then each joined source's key as stored
 * (`items__item_id`, `items__options__option_id`).
 */
export function pairKeyColumns(pair: MaterializePair): string[] {
   const names = [pair.join];
   const keys = [pair.parentKey, `${pair.join}__${pair.childKey}`];
   for (const hop of pair.hops ?? []) {
      names.push(hop.join);
      keys.push(`${names.join("__")}__${hop.key}`);
   }
   return keys;
}

/**
 * Each pair path's leaf, as a bind reads its check off the table's contract:
 * the join path its contract key names (`items.options`) and the leaf
 * source's sourceID. The key column is left out: a bind looks the check up
 * under the primary key the leaf declares now, not the one the plan names.
 */
export function pairLeavesOf(
   plan: MaterializePlan,
): { joinPath: string; sourceID: string }[] {
   return pairPathsOf(plan).map((p) => {
      const leaf = pairLeafPath(p);
      return { joinPath: leaf.names.join("."), sourceID: leaf.sourceID };
   });
}

/** A plan's pair paths: its blocks', else its one pair's. */
function pairPathsOf(plan: MaterializePlan): MaterializePair[] {
   return plan.pairBlocks?.blocks ?? (plan.pair ? [plan.pair] : []);
}

/** A `#(materialize)` plan's kind: `pair` when it stores an inlined join_many. */
export function materializeKindOf(
   plan: Pick<MaterializePlan, "pair">,
): "materialize" | "pair" {
   return plan.pair ? "pair" : "materialize";
}
