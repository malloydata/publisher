// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rollup variants: the router's rollup leg for `#(rollup)`.
 *
 * A rollup answers a query on its base by compiling the caller's own text,
 * unchanged, in a model where the base's name means the rollup. That model is
 * generated per rollup beside the author's: it imports every other name the
 * author's model has (sources, queries and givens, each from the file that
 * declares it), and declares the base's name itself, over the rollup's table:
 *
 *     import { customers, by_month, REGION } from "orders.malloy"
 *     source: orders is <the rollup's table> extend {
 *       measure: total is total__partial.sum()
 *       internal: total__partial
 *     }
 *
 * so a query naming `orders` reads the rollup, and anything else resolves as
 * the author wrote it. Givens cross a selective import by name, so a query
 * that supplies one compiles; the author's files are never rewritten.
 *
 * The table is read where it was built: by importing its build source from
 * the rollup companion and letting Malloy's build manifest substitute its
 * table, or, once its table was altered outside its build, through
 * `virtual()` on its own connection. A stored column no read gives live's
 * values (`storedRollupReads`, and the bind's own left-out columns) is not
 * declared, with every merged measure over it, so only a query reading one
 * declines (`MISSING_FIELD`).
 *
 * A rollup answers only a query it reproduces exactly (skip never bend):
 *
 * - the query compiles against it: every grouped and filtered field is in the
 *   grain (else `GRAIN_TOO_COARSE`), every measure is one it stores (else
 *   `MISSING_FIELD`);
 * - every aggregate the query computes is a stored measure's merge, read from
 *   the compiled query's IR (model/ir/prepared_query.ts,
 *   `queryLevelFacts`): an aggregate written in the query (`count()`,
 *   `x.sum()`, `stddev(…)`), in a field or a `having:`, would count the
 *   rollup's rows, and a `select:` or `index:` stage reads rows the rollup
 *   does not have (`COUNT_SEMANTICS`);
 * - a fan-out grain dimension is fixed at every aggregating level, by a
 *   `group_by:` there or above, or a `where:` to one value
 *   (`GRAIN_TOO_COARSE`);
 * - a `timezone:` it sets, at any stage or in any nest, changes nothing it
 *   reads from the rollup (the build truncated and compared in the
 *   model's default time zone): it reads no temporal field, directly or
 *   through a dimension, measure or the base's `where:`, and nothing through
 *   a join; else `TIME_ZONE`;
 * - its table is built and fresh, and the compiled SQL reads it.
 *
 * One model serves every query on the source, so its name there also carries,
 * re-declared in an `extend`, whatever a query may read beyond the rollup's
 * fields:
 *
 * - every measure the author's source computes from stored ones;
 * - every named view that compiles over the rollup, as the author wrote it
 *   (read at its compiled location), so the view's own query is what is
 *   checked, each after the views its definition builds on
 *   (`view: a is b + { … }`, at any depth). A view that does not compile over
 *   the rollup, that no longer compiles to the view the author's model holds
 *   (its file edited since) or that reads raw SQL is left out, and only a query
 *   that reads it declines; a persisted view of the name is the router's
 *   earlier leg;
 * - for a query on an extension or rename of the rolled-up source (found
 *   through the source map's base edges), the extension's dimensions
 *   over the grain alone. One that adds a `where:` (`GRAIN_TOO_COARSE`), a
 *   `timezone:` (`TIME_ZONE`), or binds a base field's name to another field
 *   (`MISSING_FIELD`) declines.
 *
 * Route, then govern (for rollups): a base variant
 * redeclares the run target over the rollup IN AN OVERLAY OF ITS OWN
 * DECLARING FILE (`declaring_file_variant.ts`), so it keeps the author's
 * `sourceID` and carries the run target's entry-point gates as note lines.
 * Under own-gate keeping (gated sources stay off) for
 * a database rollup (the gate policy, `domain/gate_policy.ts`), the router
 * lets the leg past a gated entry point; a rollup then answers only when it was
 * built for its gate (`rollupGateEnforcedAtRead`) and the pre-proof holds
 * (`proveGates`): the variant's run target is the author's `sourceID`, its
 * gates equal the live entry point's (`sameGateSet`, the rule `govern()`
 * re-proves with) and each field they read is a grain dimension. Else it is
 * skipped `ROW_LEVEL_GATE`, with a detail that never names the gate. `govern()`
 * then grafts the gates on the variant's own scope; a denial there is a defect,
 * not a routing outcome. A join branch answers past a gate only over a rollup
 * of an ungated joined source, its gate reading the query source's own plain
 * columns (`joinGateDecline`), redeclared in its declaring file with its gates
 * (`compileJoinGated`) and proven by `joinGraft`.
 *
 * Rollups are offered in the plan's order, cheapest read first (coarsest);
 * the first that answers is used.
 */

import { compileFacts } from "../../model/compile_facts";
import { surfaceOf } from "../../governance/surface_view";
import { activeName, fieldNameOf } from "../../model/ir/fields";
import { mkSourceID, parseSourceID } from "../../core/source_identity";
import type { RollupQuery } from "./rollup_gates";
import type { QueryReads } from "../text/refined_sources";
import {
   type ReachingQuery,
   rollupQueryFacts,
   type RollupReach,
   rollupReaches,
} from "./rollup_query_kind";
import type {
   DerivedMeasure,
   ExtensionDimension,
   StoredRollupReads,
   VariantTarget,
   VariantUse,
} from "./rollup_variant_text";
import { ROLLUP_AUTHOR_COPY_SUFFIX } from "../../core/variant_copy";
import { VariantCompileCache } from "./variant_compile_cache";
import { requireUnique, verdictOf, type KeyVerdict } from "../domain/key_check";
import {
   primaryKeyOf,
   modelDefOf,
   queryTimezoneOf,
   recordedTimezoneOf,
   timezoneOf,
} from "../../model/ir/compiled_model";
import type {
   ModelDef,
   ModelMaterializer,
   QueryMaterializer,
} from "@malloydata/malloy";
import * as path from "path";
import { logger } from "../../../logger";
import { fileURLToPath, pathToFileURL } from "url";
import { EMPTY_BUILD_MANIFEST } from "@malloydata/malloy";
import type { ModelConnectionInput } from "../../model/model_runtime";
import { overlayKey } from "../../core/overlay_key";
import {
   backtickedName,
   doubleQuotedString,
   identifier,
} from "../../core/malloy_text";
import {
   argumentsBoundOver,
   fieldNameReads,
   sourceDelta,
   type SourceDelta,
   addsNothing,
   sourceRenamed,
} from "../../model/ir/source_graph";
import {
   definitionTextAt,
   extractRunQueryCall,
   extractRunViewCall,
   malloyIdentifiers,
} from "../../core/query_text";
import type { TextRange } from "../../core/text_span";
import {
   aggregateOutsideJoin,
   namedViewsRead,
   aggregateWrittenThroughJoin,
   queryFieldUsagePaths,
   queryLevelFacts,
   computesAggregate,
   readPreparedQuery,
   readsRawSql,
   resolveStructRefSource,
   setsTimezone,
   sourceFieldJoinReads,
   type QueryLevelFacts,
} from "../../model/ir/prepared_query";
import { servedPackageFiles } from "../text/package_files";
import { COMPILED_TEXTS, type ModelFacts } from "../../model/version_facts";
import {
   generateRollupBuildFile,
   packageRelativeSourceID,
   readsBuildCopy,
   rollupBuildCopyName,
   rollupBuildCopyText,
   rollupCompanionURLOf,
   viewNoteTexts,
} from "../text/read_text";
import { type RollupVariantPlan } from "../domain/table_plans";
import { grainPathOf } from "../domain/rollup_grain";
import {
   annotatedJoinedOutput,
   carryJoinedFieldAnnotations,
} from "../../model/ir/joined_field_output";
import { SourceMap, type SourceNode } from "../text/source_map";
import { relativeImport } from "./author_imports";
import {
   checkJoinCoverage,
   joinedKeyProblem,
   joinRollupBranches,
   parentKeyProblem,
   unmatchedRowProblem,
   wideIntegerKeyDetail,
   type JoinRollupBranch,
} from "./join_rollup";
import {
   compileDeclaringFileVariant,
   lineBreaksIn,
} from "./declaring_file_variant";
import type {
   GraftRuntime,
   GraftScope,
} from "../../governance/gate_classification";
import { type EnforcedGates } from "../../governance/access_record";
import { sameGateSet } from "../../governance/query_governor";
import { type ColumnCast } from "./stored_typed_source";
import { alteredColumnsDetail, namesOf } from "./view_variants";
import { SavedVariants, UNREAD_DETAIL } from "./saved_copy";
import {
   canonicalStoredSchema,
   isZonedTimestamp,
   nativeTypeLookup,
   storedColumnReadPlan,
   storedTypeServesAs,
} from "../stored_column_types";
import {
   type Binding,
   checkedKeyIs,
   heldReadBinding,
   type KeyedTable,
   manifestUnderCompilerKey,
   type Pinned,
   unaddressedHandle,
} from "../domain/binding";
import { mergesSpellings } from "../domain/column_contract";
import {
   isDeclineOf,
   LegDecline,
   LOST_DETAIL,
   withMemberDeclines,
} from "../domain/leg_decline";
import type { MaterializedTableCatalog } from "./query_path";
import { queryShapeOf } from "./query_path";
import { reportQueryWalk } from "./query_walks";
import { runTargetName } from "./run_target";

import { reportedVariantCompile } from "./compile_timing";
import {
   contractSkip,
   gateReadsLeftOut,
   joinGateDecline,
   liveEntryPointGates,
   proveGates,
   proveGivenTerms,
   writtenGatesOf,
} from "./rollup_gates";
import {
   databaseRollupSource,
   flagLine,
   grainColumns,
   parentAlias,
   pathGrainEntries,
   queryModelText,
   sourceOverRollup,
   storedRollupDeclaration,
} from "./rollup_variant_text";
import { zoneDecline } from "./rollup_zone";
import { compileFile } from "../../core/compile_root";

export { liveEntryPointGates };

type VirtualMap = Map<string, Map<string, string>>;

/** The query was not on a source with rollups: the leg does not apply. */
class NoRollupForQuery extends Error {}

/** What the variant reads from the model that owns it. */
interface RollupVariantHost {
   modelPath(): string;
   modelDef(): unknown;
   /** What the version knows of the model; undefined with no compile. */
   facts(): ModelFacts | undefined;
   /** The package's planned tables, to find each rollup's address. */
   catalog(): MaterializedTableCatalog | undefined;
   /**
    * The rollups one source declares, as the planner reads them
    * (`plan/rollup_plan.ts`): passed in by the model, since serving never
    * imports the planner.
    */
   planSourceRollups(
      map: SourceMap,
      node: SourceNode,
      ctx: {
         packageRelativeSourceID(sourceID: string): string;
      },
   ): { plans: RollupVariantPlan[] };
   /**
    * Whether a planned rollup's base gate is enforced when it is read, by the
    * planner's one answer (`plan/rollup_plan.ts`), which the build plan and
    * the bind ask too.
    */
   rollupGateEnforcedAtRead(plan: RollupVariantPlan): boolean;
}

/** A rollup's answer, for the router. */
interface RollupAnswer {
   runnable: QueryMaterializer;
   /** The rollup that answered: its name, for the path report. */
   rollupSourceName: string;
   /** The `sourceID` of the source that declares it. */
   rollupBaseSourceID: string;
   /**
    * For a rollup altered outside its build: how its `virtual()` handle
    * resolves on its own connection.
    */
   virtualMap?: VirtualMap;
   /** For a rollup altered outside its build: its binding. */
   binding?: Binding;
   /**
    * For a database rollup: the table the build manifest substitutes, as
    * the compiled SQL names it, so a check of the stored table's own
    * definition (its collation) reads that table.
    */
   databaseTablePath?: string;
   /** For a database rollup: its table's content address (its contract's key). */
   databaseTableId?: string;
   /**
    * For a database rollup whose address is not Malloy's key for it: the run
    * that answers reads its entry under that key too.
    */
   keyedTable?: KeyedTable;
   /**
    * Where `govern()` grafts the run target's gates on the variant: set
    * for every base variant, and for a join branch answered past an
    * entry-point gate; the one such an answer is governed on.
    */
   graftScope?: GraftScope;
}

/** A join branch that does not apply to this query: it reads nothing through the join. */
class JoinNotRead extends Error {}

interface CompiledVariant {
   materializer?: ModelMaterializer;
   /** A base variant's compiled model, where `govern()` grafts. */
   modelDef?: ModelDef;
   /** The runtime a base variant compiled in, which a graft reloads through. */
   runtime?: GraftRuntime;
   /** The compile's cache key and generation: its graft cache scope. */
   cacheScope?: string;
   error?: string;
   /**
    * Why a held rollup's stored columns cannot read as live's
    * ({@link storedRollupReads}), so the query answers live.
    */
   refusal?: string;
   /**
    * Why a query that does not compile against the variant may not: the
    * stored columns it leaves out, which no read gives live's values.
    */
   unreadDetail?: string;
   /** Of one that was saved: the key Malloy substitutes its database table under. */
   compilerKey?: string;
   /** Its save could not be read: {@link error} says why. */
   unread?: true;
}

/** One model's rollup variants. */

/** Declines a Postgres or BigQuery rollup whose one row stands for several spellings of a string. */
function checkSpellings(pinned: Pinned, tableId: string | undefined): void {
   const contract =
      tableId === undefined
         ? undefined
         : pinned.snapshot.contracts?.get(tableId);
   if (contract && mergesSpellings(contract)) {
      throw new LegDecline(
         "rollup_merged_spellings",
         "the rollup stores a string that reads different spellings as equal, or whose collation is not known",
      );
   }
}

/**
 * A decline for what the query's source does that no rollup reproduces,
 * from the query alone: its own time zone, or raw SQL.
 */
function sourceShapeDecline(query: RollupQuery): LegDecline | undefined {
   // A source with its own `timezone:` truncated and compared its times in
   // that zone when the rollup was built; the variant redeclares it over
   // the rollup without one, so a time grain dimension would be read, and
   // a grafted gate or a caller's filter on it compared, in another zone:
   // live's answer would differ, and a truncation gate would admit groups
   // live refuses.
   if (query.timeZoned) {
      return new LegDecline(
         "rollup_time_zone",
         "the query's source sets its own time zone, which the rollup's stored times are not read in",
         { shapeCheck: true },
      );
   }
   // A view's `where: sql_boolean("${TABLE}.region = …")` reads a column
   // no field reference names, so no grain check sees it.
   if (query.rawSql) {
      return new LegDecline(
         "rollup_missing_field",
         "the query reads raw SQL (`sql_*`), whose columns the rollup may not keep",
         { shapeCheck: true },
      );
   }
   return undefined;
}

export class RollupVariantServe {
   private packagePath?: string;
   private packageConfig?: ModelConnectionInput;
   /** The compiled variants, by key: a graft cache scope per generation. */
   private readonly compiled = new VariantCompileCache<CompiledVariant>();
   private readonly saved = new SavedVariants();
   /** Of each saved model, what {@link graftedAs} gives for each name. */
   private readonly grafted = new WeakMap<ModelDef, Map<string, ModelDef>>();
   /**
    * Compiled variants whose failure was warned about: each is cached for its
    * binding, so every later attempt would repeat the same warning.
    */
   private warnedFailures = new WeakSet<CompiledVariant>();
   private planMemo?: {
      modelDef: unknown;
      byBase: Map<string, RollupVariantPlan[]>;
      /** Each source's join branches, by its `sourceID`. */
      joinBranches?: Map<string, ReturnType<typeof joinRollupBranches>>;
      /** What each source the model declares is built on ({@link reaches}). */
      builtOn?: Map<string, ReadonlySet<string>>;
      /**
       * The pre-filtered rollup list: each source a rollup can answer
       * (its own, one through its extends and renames, or one through a
       * join), with its target and join branches, by `sourceID`. Built
       * with the plans; a source absent from it has none.
       */
      candidates?: ReadonlyMap<string, RollupCandidates>;
      /**
       * What a query on each candidate source declines by before reading
       * its own shape ({@link RollupStatics}), by `sourceID`: the same for
       * every query on the source, so read with the plans.
       */
      statics?: ReadonlyMap<string, RollupStatics>;
   };

   constructor(private readonly host: RollupVariantHost) {}

   setContext(packagePath: string, packageConfig: ModelConnectionInput): void {
      this.packagePath = packagePath;
      this.packageConfig = packageConfig;
      this.planMemo = undefined;
      this.invalidate();
   }

   invalidate(): void {
      this.compiled.invalidate();
      this.saved.invalidate();
   }

   /** Every rollup a source this model can see declares, by base `sourceID`. */
   private plansByBase(): Map<string, RollupVariantPlan[]> {
      const modelDef = this.host.modelDef();
      const memo = this.planMemo;
      if (memo && memo.modelDef === modelDef) {
         return memo.byBase;
      }
      const byBase = new Map<string, RollupVariantPlan[]>();
      const packagePath = this.packagePath;
      if (modelDef && packagePath) {
         const map = SourceMap.of(modelDef);
         for (const node of map.nodes()) {
            const { plans } = this.host.planSourceRollups(map, node, {
               packageRelativeSourceID: (id) =>
                  packageRelativeSourceID(packagePath, id),
            });
            if (plans.length > 0) byBase.set(node.sourceID, plans);
         }
      }
      const built: NonNullable<typeof this.planMemo> = {
         modelDef,
         byBase,
      };
      this.planMemo = built;
      const candidates = new Map<string, RollupCandidates>();
      const statics = new Map<string, RollupStatics>();
      if (modelDef && byBase.size > 0) {
         for (const node of SourceMap.of(modelDef).nodes()) {
            const c = this.walkCandidates(node.sourceID);
            if (c.target || c.branches.length > 0) {
               candidates.set(node.sourceID, c);
               statics.set(
                  node.sourceID,
                  rollupStaticsOf(node.def as object, modelDef, c),
               );
            }
         }
      }
      built.candidates = candidates;
      built.statics = statics;
      return byBase;
   }

   /** What a query on `sourceID` could read a rollup through: the walks. */
   private walkCandidates(sourceID: string): RollupCandidates {
      const target = this.rollupTarget(sourceID);
      return {
         ...(target ? { target } : {}),
         branches: this.joinBranchesOf(sourceID),
      };
   }

   /**
    * {@link walkCandidates} for a query on `sourceID`: looked up in the
    * list built with the plans, walked (and counted) only when no list was
    * built.
    */
   private candidatesFor(sourceID: string): RollupCandidates {
      this.plansByBase();
      const list = this.planMemo?.candidates;
      if (list !== undefined) return list.get(sourceID) ?? NONE;
      reportQueryWalk("rollup_candidates");
      return this.walkCandidates(sourceID);
   }

   /**
    * {@link candidatesFor} under the tables of `pinned`. A model that was saved is
    * of the source that declares the rollup: it answers for that source by any of
    * its names, and for no source that extends or joins it.
    */
   private candidatesOver(
      { snapshot }: Pinned,
      sourceID: string,
   ): AskedCandidates {
      const candidates = this.candidatesFor(sourceID);
      const { target } = candidates;
      if (!snapshot.models) return candidates;
      if (!target?.extension) return { ...candidates, branches: [] };
      const asked = target.plans[0]?.baseSourceID;
      if (asked !== undefined && this.renames(sourceID, asked)) {
         return { target: { plans: target.plans }, branches: [], asked };
      }
      const decline = new LegDecline(
         "rollup_missing_field",
         "a rollup answers the queries on the source that declares it, not those on a source that extends it",
      );
      return { target, branches: [], decline };
   }

   /**
    * {@link rollupStaticsOf} for a query on `sourceID`: looked up in what
    * the plans recorded, else walked on the query's own compile of the
    * source (and counted).
    */
   private staticsFor(
      sourceID: string,
      struct: object,
      modelDef: unknown,
      candidates: RollupCandidates,
   ): RollupStatics {
      const recorded = this.planMemo?.statics?.get(sourceID);
      if (recorded) return recorded;
      reportQueryWalk("rollup_candidates");
      return rollupStaticsOf(struct, modelDef, candidates);
   }

   /** Whether any source this model can see declares a rollup. */
   hasRollups(): boolean {
      return this.plansByBase().size > 0;
   }

   /**
    * The rollups, with their bases' names in this model and the grain
    * dimensions a query may name (none `private` or `internal`), for the
    * path report. A rollup of a gated base has no grain: a gate's fields are
    * grain dimensions, and the report never names what a gate reads.
    */
   rollups(): {
      rollupSourceName: string;
      baseSourceName: string;
      baseSourceID: string;
      grain?: string[];
   }[] {
      const map = SourceMap.of(this.host.modelDef());
      return [...this.plansByBase().values()].flat().map((p) => {
         const hidden = new Set([
            ...(p.internalGrain ?? []),
            ...(p.privateGrain ?? []),
         ]);
         return {
            rollupSourceName: p.rollupSourceName,
            baseSourceName: map.node(p.baseSourceID)?.name ?? p.baseSourceName,
            baseSourceID: p.baseSourceID,
            ...(p.baseGated
               ? {}
               : { grain: p.grainDimensions.filter((g) => !hidden.has(g)) }),
         };
      });
   }

   /**
    * Answer `queryString` from the coarsest rollup that reproduces it, or throw
    * a {@link LegDecline} (the last rollup's reason) or
    * {@link NoRollupForQuery}.
    */
   async attempt(args: {
      queryString: string;
      givens: Record<string, unknown> | undefined;
      /** The caller's own compile against the author's model. */
      authorRunnable: QueryMaterializer;
      /** The query's pinned tables: its rollup tables and build manifest. */
      pinned: Pinned;
   }): Promise<RollupAnswer> {
      this.compiled.over(args.pinned);
      const modelDef = this.host.modelDef();
      const prepared = await readPreparedQuery(args.authorRunnable);
      // The run target must be a source this model names, by name: an inline
      // extension (`orders extend { … } -> …`) adds fields a rollup lacks.
      const localName = runTargetName(
         prepared.structRef,
         prepared.modelDef ?? (modelDef as never),
      );
      const struct = resolveStructRefSource<{ sourceID?: unknown }>(
         prepared.structRef,
         prepared.modelDef ?? (modelDef as never),
      );
      const sourceID =
         typeof struct?.sourceID === "string" ? struct.sourceID : undefined;
      // The rollups a query on its source could read, from the list the
      // plans were read with: its own, through its bases, or through a join
      // whose joined source has rollups.
      const candidates =
         localName && sourceID
            ? this.candidatesOver(args.pinned, sourceID)
            : NONE;
      const target = candidates.target;
      const branches = candidates.branches;
      if (
         !localName ||
         !sourceID ||
         !struct ||
         (!target && branches.length === 0)
      ) {
         throw new NoRollupForQuery("the query's source declares no rollup");
      }
      const plans = target?.plans ?? [];
      // The source's own facts, recorded with the plans: its live entry
      // point's gates (as the governor walks them: a query reaches here past
      // them only when the router let the leg through), its zone, its
      // extension's verdict and each join branch's gate decline.
      const statics = this.staticsFor(
         sourceID,
         struct,
         prepared.modelDef ?? modelDef,
         candidates,
      );
      const gates = statics.gates;
      const shape = queryShapeOf(prepared.query, struct, {
         sourceName: localName,
      });
      // Anywhere in the query, a nest's own `timezone:` included: the build
      // evaluated the grain's dimensions and the measures in the model's
      // zone, so a zoned query is read from a rollup only where nothing the
      // build evaluated depends on the zone (`zoneDecline`).
      const zoned = setsTimezone(prepared.query)
         ? { usage: queryFieldUsagePaths(prepared) }
         : undefined;
      // The reason reported is the first rollup's that got past the grain
      // and measure check (the one closest to answering), else the first's.
      let first: LegDecline | undefined;
      let closest: LegDecline | undefined;
      // Each rollup's own decline, by its synthesized source name: the path
      // report gives each rollup its own reason.
      const members = new Map<string, LegDecline>();
      // An extension that adds more than fields, or a source that invokes
      // the rolled-up one with other arguments, declines its base's rollups;
      // its own joins' rollups are still tried.
      let ownPlans = plans;
      let extension: RollupQuery["extension"];
      const verdict = target?.extension ? statics.extension : undefined;
      const declined =
         verdict && "decline" in verdict
            ? verdict.decline
            : (candidates.decline ??
              (plans.length > 0
                 ? boundArgumentsDecline(
                      SourceMap.of(modelDef).definitionsAbove(
                         struct,
                         plans[0].baseSourceID,
                      ),
                      SourceMap.of(modelDef).node(plans[0].baseSourceID)?.def,
                      plans[0].baseSourceName,
                   )
                 : undefined));
      if (declined) {
         first = declined;
         ownPlans = [];
         for (const plan of plans) members.set(plan.rollupSourceName, declined);
      } else if (target?.extension) {
         extension = {
            baseDef: target.extension.baseDef,
            ...(verdict && "delta" in verdict ? { delta: verdict.delta } : {}),
         };
      }
      // The views the query reads by name: the one its text runs,
      // and each it nests, carried onto the variant as the author wrote them,
      // so the view's own query is what compiles against the rollup and is
      // checked for coverage.
      const call = extractRunViewCall(args.queryString);
      const views = namedViewsRead(
         prepared,
         struct,
         call && call.source === localName ? call.view : undefined,
      );
      const query: RollupQuery = {
         localName,
         sourceID: candidates.asked ?? sourceID,
         struct,
         shape,
         views,
         rawSql: readsRawSql(prepared.query),
         timeZoned: statics.timeZoned,
         ...(gates ? { gates } : {}),
         ...(zoned ? { zoned } : {}),
         ...(extension ? { extension } : {}),
      };
      for (const plan of ownPlans) {
         try {
            return await this.attemptOne(plan, query, args);
         } catch (error) {
            if (!isDeclineOf(error, "rollup")) throw error;
            first ??= error;
            if (!error.shapeCheck) closest ??= error;
            members.set(plan.rollupSourceName, error);
         }
      }
      // Then a joined source's rollup, read through the join: the
      // join branches, inside the rollup step.
      const usage = branches.length > 0 ? queryFieldUsagePaths(prepared) : [];
      for (const [i, { branch, refusal }] of branches.entries()) {
         // Through a join, a zoned query is read from the joined source's
         // rollup by the same rule as its own: what the query reads
         // through the join, and the grain the join meets, must not depend
         // on the zone the build evaluated it in.
         if (zoned) {
            const zone = zoneDecline(
               branch.plan,
               SourceMap.of(this.host.modelDef()).node(branch.plan.baseSourceID)
                  ?.def as object | undefined,
               usage === undefined
                  ? undefined
                  : usage
                       .filter((p) => p[0] === branch.join.name)
                       .map((p) => p.slice(1)),
               // A join branch past an entry point's gate declines below.
               undefined,
               branch.plan.grainDimensions.map((d) => d.split(".")),
            );
            if (zone) {
               first ??= zone;
               members.set(branch.plan.rollupSourceName, zone);
               continue;
            }
         }
         // Past an entry-point gate (the ungated-rows rule for rollups), a
         // join branch answers only when the gate reads the query source's
         // own plain columns, none through a join, and its joined base is
         // ungated: the gate is grafted on the variant's query source, whose
         // rows are the author's, so it filters them as live does before
         // the re-pointed join is read (`joinGateDecline`).
         if (gates) {
            const gated = statics.branchGates[i];
            if (gated) {
               first ??= gated;
               members.set(branch.plan.rollupSourceName, gated);
               continue;
            }
         }
         try {
            return await this.attemptJoin(branch, refusal, {
               localName,
               sourceID,
               shape,
               prepared,
               struct,
               usage,
               args,
               ...(gates ? { gates } : {}),
            });
         } catch (error) {
            if (error instanceof JoinNotRead) continue;
            if (!isDeclineOf(error, "rollup")) throw error;
            first ??= error;
            if (!error.shapeCheck) closest ??= error;
            members.set(branch.plan.rollupSourceName, error);
         }
      }
      const summary = closest ?? first;
      if (!summary) throw new NoRollupForQuery("no rollup");
      throw withMemberDeclines(summary, members);
   }

   /**
    * The rollups that can answer a query on `sourceID`: its own, or
    * those of the nearest source it extends or renames, through `extend` and
    * rename hops only, among the model's own declarations (a caller's
    * `source:` in the query text is never one). A query-shaped hop starts new
    * rows, so it ends the walk.
    */
   private rollupTarget(sourceID: string):
      | {
           plans: RollupVariantPlan[];
           extension?: RollupQuery["extension"];
        }
      | undefined {
      const byBase = this.plansByBase();
      const own = byBase.get(sourceID);
      if (own && own.length > 0) return { plans: own };
      const map = SourceMap.of(this.host.modelDef());
      for (const baseID of map.refinementChain(sourceID).slice(1)) {
         const plans = byBase.get(baseID);
         const baseNode = map.node(baseID);
         if (plans && plans.length > 0 && baseNode) {
            return { plans, extension: { baseDef: baseNode.def } };
         }
      }
      return undefined;
   }

   /** Whether the source at `sourceID` is only another name for the one at `baseID`. */
   private renames(sourceID: string, baseID: string): boolean {
      const modelDef = this.host.modelDef() as ModelDef;
      const def = SourceMap.of(modelDef).node(sourceID)?.def;
      return def !== undefined && sourceRenamed(def, modelDef) === baseID;
   }

   /** What a query says of itself, for the path report. */
   readonly queryFacts = rollupQueryFacts;

   /**
    * How a query reaches the source of each rollup, for the path report.
    * What a declared source is built on is read once, from its file's text,
    * and kept with the plans.
    */
   reaches(
      query: ReachingQuery,
      readBuiltOn: (reads: QueryReads) => ReadonlySet<string>,
   ): ReadonlyMap<string, RollupReach> {
      const modelDef = this.host.modelDef() as ModelDef;
      const map = SourceMap.of(modelDef);
      const bases = this.plansByBase().keys();
      const kept = (this.planMemo!.builtOn ??= new Map());
      const builtOn = (reads: QueryReads) => {
         const isDeclared = (id: string) => map.node(id) !== undefined;
         const out = new Set(readBuiltOn({ ...reads, answered: isDeclared }));
         for (const id of [...out].filter(isDeclared)) {
            let under = kept.get(id);
            if (!under) {
               under = readBuiltOn({ ids: [id], sources: [] });
               kept.set(id, under);
            }
            for (const up of under) out.add(up);
         }
         return out;
      };
      const { struct, chain } = query;
      const own = map.node(chain[0] ?? "")?.def;
      return rollupReaches(bases, query, builtOn, (baseID) => {
         if (own) return sourceRenamed(own, modelDef) === baseID;
         const base = map.node(baseID)?.def as Record<string, unknown>;
         return addsNothing(struct as Record<string, unknown>, base, query);
      });
   }

   /**
    * The join branches the joins of source `sourceID` offer, each with why it
    * cannot be used, if it cannot. Read through the source map's join
    * readers; memoised with the plans.
    */
   private joinBranchesOf(
      sourceID: string,
   ): ReturnType<typeof joinRollupBranches> {
      const byBase = this.plansByBase();
      const memo = this.planMemo;
      const cached = memo?.joinBranches?.get(sourceID);
      if (cached) return cached;
      const map = SourceMap.of(this.host.modelDef());
      const filter = map.filterJoinsOf(sourceID);
      const joins = map.joinsOf(sourceID);
      const branches = joinRollupBranches(
         joins,
         byBase,
         // Unknown reads count as reading every join.
         filter === undefined || filter.nested
            ? new Set(joins.map((j) => j.name))
            : filter.joins,
         primaryKeyOf(map.node(sourceID)?.def),
         (id) => map.node(id)?.def,
      );
      if (memo) {
         memo.joinBranches ??= new Map();
         memo.joinBranches.set(sourceID, branches);
      }
      return branches;
   }

   /**
    * Answer from a joined source's rollup, read at its grain through the
    * re-pointed join (see join_rollup.ts), or throw a {@link LegDecline}
    * ({@link JoinNotRead} when the query reads nothing through the join).
    */
   private async attemptJoin(
      branch: JoinRollupBranch,
      refusal: ReturnType<typeof joinRollupBranches>[number]["refusal"],
      q: {
         localName: string;
         sourceID: string;
         shape: ReturnType<typeof queryShapeOf>;
         prepared: Awaited<ReturnType<typeof readPreparedQuery>>;
         struct: unknown;
         usage: string[][] | undefined;
         args: Parameters<RollupVariantServe["attempt"]>[0];
         /** The live entry point's gates, when the leg is past them. */
         gates?: EnforcedGates;
      },
   ): Promise<RollupAnswer> {
      const { plan, join } = branch;
      const name = join.name;
      const declined = joinBranchDecline(name, q.usage, refusal);
      if (declined) throw declined;
      // The build truncated and filtered times in the joined source's time
      // zone; live reads the joined rows in the query source's.
      const childDef = SourceMap.of(this.host.modelDef()).node(
         plan.baseSourceID,
      )?.def as JoinedSourceDef | undefined;
      const parentZone = recordedTimezoneOf(q.struct);
      if ((recordedTimezoneOf(childDef) ?? "") !== (parentZone ?? "")) {
         throw new LegDecline(
            "rollup_time_zone",
            `\`${name}\` is read in the query source's time zone, and its rollup was built in its own`,
            { shapeCheck: true },
         );
      }
      // A path grain is read only on the base's own variant: through a
      // join, the joined source's rollup declares no record of it.
      const grain = new Set(
         plan.grainDimensions.filter((g) => grainPathOf(g) === undefined),
      );
      const measures = new Set(plan.rollupMeasures.map((m) => m.name));
      const coarse =
         joinGrainDecline(name, q.shape, grain, measures) ??
         joinOneDecline(
            plan,
            {
               groupedBy: readThroughJoin(name, q.shape.groupedBy),
               filteredBy: readThroughJoin(name, q.shape.filteredBy),
               measures: readThroughJoin(name, q.shape.measures),
            },
            (join) => this.grainJoinKeyUniqueness(plan, join, q.args.pinned),
         );
      if (coarse) throw coarse;
      const missing = joinCoverageDecline(name, q.shape, grain, measures);
      if (missing) throw missing;
      // Every level reads rows by groups: a `select:` or `index:` stage would
      // read the rollup's rows, one per group, not the joined rows.
      const levels = queryLevelFacts(q.prepared);
      const rowLevel = levels ? nonReduceLevel(levels) : "unreadable";
      if (rowLevel !== undefined) {
         throw new LegDecline(
            "rollup_count_semantics",
            rowLevel === "unreadable"
               ? "the query has no stage the rollup can answer"
               : `a ${rowLevel} stage reads the joined rows, which the rollup does not keep`,
         );
      }
      const written = aggregateWrittenThroughJoin(q.prepared, q.struct, name);
      if (written !== undefined) {
         throw new LegDecline(
            "rollup_count_semantics",
            `\`${written}\` aggregates the rows of \`${name}\` itself, which its rollup does not keep`,
         );
      }
      if (q.usage === undefined) {
         throw new LegDecline(
            "rollup_count_semantics",
            "the query's reads could not be traced",
         );
      }
      // Fan-out grains and join-level measures through the join: a fan-out
      // grain dimension, and the other grain dimensions of a join-level sum or
      // count, grouped or fixed at every level that aggregates through the
      // join.
      if (levels) {
         const loose = checkJoinCoverage(
            branch,
            levels,
            sourceFieldJoinReads(q.struct, name),
         );
         if (loose) throw new LegDecline(loose.code, loose.callerDetail);
      }
      const read = new Set(
         q.usage
            .filter((p) => p[0] === name && p.length === 2)
            .map((p) => p[1] as string),
      );
      this.checkJoinKeys(branch, q, q.usage, childDef, read);
      const table = this.tableOf(plan, q.args.pinned);
      if (!table) {
         throw this.noFreshTable(plan, q.args.pinned);
      }
      const wide = wideIntegerKeyDetail(
         join,
         (childDef as { dialect?: unknown } | undefined)?.dialect,
         nativeTypeLookup(table.nativeSchema),
      );
      if (wide) throw new LegDecline("rollup_count_semantics", wide);
      return this.answerJoinDatabase(branch, q, table);
   }

   /**
    * The join branch's key checks: that live's rows and
    * the variant's are the same rows through the re-pointed join, else a
    * {@link LegDecline} (`rollup_count_semantics`). `read` are the joined
    * source's fields the query reads through the join.
    */
   private checkJoinKeys(
      branch: JoinRollupBranch,
      q: Parameters<RollupVariantServe["attemptJoin"]>[2],
      usage: readonly (readonly string[])[],
      childDef: JoinedSourceDef | undefined,
      read: ReadonlySet<string>,
   ): void {
      const { plan, join } = branch;
      const name = join.name;
      // A join_one the data does not keep unique repeats each parent row
      // once per joined row live, and every aggregate not taken at the join
      // counts the repeats; the rollup holds one row per key. Served only
      // when the rollup's build checked the key unique over the rows it
      // grouped: then live's rows and the variant's
      // are the same rows.
      if (join.relationship === "one") {
         const outside = aggregateOutsideJoin(q.prepared, q.struct, name);
         const verdict: KeyVerdict =
            outside === undefined
               ? "unknown"
               : this.keyUniqueness(plan, join.keyColumn, q.args.pinned);
         if (outside !== undefined && !requireUnique(verdict)) {
            throw new LegDecline(
               "rollup_count_semantics",
               verdict === "repeated"
                  ? `${outside} aggregates rows outside the join_one \`${name}\`, whose key the data holds more than once, so live repeats those rows; its rollup holds one row per key`
                  : `${outside} aggregates rows outside the join_one \`${name}\`, which live repeats for each of its rows, and its key was not checked unique when its rollup was built; its rollup holds one row per key`,
            );
         }
      }
      // A join read as a join_many: each rollup row is met by every parent
      // row sharing its key, so the query source's key must be unique and
      // never NULL, as the rollup's build found it.
      const keyProblem = parentKeyProblem(
         branch,
         this.parentKeyUniqueness(plan, q.struct, q.args.pinned),
      );
      if (keyProblem !== undefined) {
         throw new LegDecline("rollup_count_semantics", keyProblem);
      }
      // Another join_one the query reads, known not to keep its key unique:
      // live's rows repeat through it, and re-pointing this join changes how
      // Malloy aggregates over those repeats, so the answers part. Unknown is
      // served.
      const repeating = this.nonUniqueJoinOneRead(
         q.struct,
         name,
         usage,
         q.args.pinned,
      );
      if (repeating !== undefined) {
         throw new LegDecline(
            "rollup_count_semantics",
            `the query reads the join_one \`${repeating}\`, whose key the data holds more than once, so live repeats rows through it`,
         );
      }
      const childFields = new Map(
         (childDef?.fields ?? []).map((f) => [activeName(f), f]),
      );
      const isBareColumn = (
         f: { e?: unknown; join?: unknown } | undefined,
      ): boolean =>
         f !== undefined && f.e === undefined && f.join === undefined;
      // A join of the joined source keyed on one of its own columns: that
      // column is NULL on an unmatched parent's row, which meets no row.
      const childJoins = SourceMap.of(this.host.modelDef()).joinsOf(
         plan.baseSourceID,
      );
      const innerMeetingNoRow = (joinName: string) =>
         childJoins.find(
            (j) =>
               j.name === joinName &&
               j.relationship !== "cross" &&
               j.baseKey !== undefined &&
               !!j.condition &&
               !j.condition.nested &&
               [...j.condition.joins].every((c) => c === j.name) &&
               isBareColumn(childFields.get(j.baseKey)),
         );
      const problem = unmatchedRowProblem(
         branch,
         read,
         (operand) => {
            if (operand.length === 1) {
               return isBareColumn(childFields.get(operand[0] as string));
            }
            const inner = innerMeetingNoRow(operand[0] as string);
            const innerFields = (inner?.fields ?? []) as {
               name?: unknown;
               as?: unknown;
               e?: unknown;
               join?: unknown;
            }[];
            return (
               inner !== undefined &&
               isBareColumn(
                  innerFields.find((f) => activeName(f) === operand[1]),
               )
            );
         },
         (joinName) => innerMeetingNoRow(joinName) !== undefined,
      );
      if (problem !== undefined) {
         throw new LegDecline("rollup_count_semantics", problem);
      }
      // The joined source's own key, when the join is keyed on another
      // column: live counts and sums its rows once per non-NULL key.
      const joinedProblem = joinedKeyProblem(
         branch,
         read,
         primaryKeyOf(childDef),
         this.parentKeyUniqueness(
            plan,
            { sourceID: plan.baseSourceID },
            q.args.pinned,
         ),
      );
      if (joinedProblem !== undefined) {
         throw new LegDecline("rollup_count_semantics", joinedProblem);
      }
   }

   /**
    * Answer a join branch over a database rollup: the query compiled against
    * the variant, read through the build manifest, whose SQL must read the
    * rollup's table; else a {@link LegDecline}.
    */
   private async answerJoinDatabase(
      branch: JoinRollupBranch,
      q: Parameters<RollupVariantServe["attemptJoin"]>[2],
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
   ): Promise<RollupAnswer> {
      const { plan, join } = branch;
      const name = join.name;
      // Altered outside its build: its table is read only through a typed
      // source, which a join branch over the substitution cannot take.
      if (table.binding) {
         throw new LegDecline(
            "rollup_missing_field",
            `the rollup of \`${name}\` was altered outside its build, and a join branch reads its table only as built`,
         );
      }
      const variant = await this.compiledVariant(
         plan,
         {
            kind: "join",
            localName: q.localName,
            branch,
            ...(q.gates ? { gated: { sourceID: q.sourceID } } : {}),
         },
         table,
         q.args.pinned,
         this.calledQueryURL(q.args.queryString),
      );
      if (!variant.materializer) {
         this.warnCompileFailure(
            variant,
            "A #(rollup) join-to-rollup variant did not compile; the query is answered live",
            {
               modelPath: this.host.modelPath(),
               rollup: plan.rollupSourceName,
               join: name,
               error: variant.error,
            },
         );
         throw new LegDecline(
            "rollup_missing_field",
            "the query does not compile against the rollup",
         );
      }
      const runnable = (
         await surfaceOf(variant.materializer)
      ).loadRestrictedQuery(q.args.queryString);
      const databaseTable =
         table.sourceEntityId !== undefined
            ? q.args.pinned.compilerManifest.entries[table.sourceEntityId]
                 ?.tableName
            : undefined;
      if (!databaseTable) {
         throw this.noFreshTable(plan, q.args.pinned, table.sourceEntityId);
      }
      let result;
      try {
         result = await compileFacts(runnable, {
            ...(q.args.givens ? { givens: q.args.givens as never } : {}),
            buildManifest: manifestUnderCompilerKey(
               q.args.pinned.store.file(q.args.pinned.compilerManifest),
               table.keyedTable,
            ),
         } as never);
      } catch {
         throw new LegDecline(
            "rollup_missing_field",
            notCompiledDetail(variant),
         );
      }
      if (!result.sqlIncludes(databaseTable)) {
         throw new LegDecline(
            "rollup_not_built",
            "the rollup has no fresh table",
         );
      }
      checkSpellings(q.args.pinned, table.sourceEntityId);
      return {
         runnable,
         rollupSourceName: plan.rollupSourceName,
         rollupBaseSourceID: plan.baseSourceID,
         databaseTablePath: databaseTable,
         ...(table.sourceEntityId !== undefined
            ? { databaseTableId: table.sourceEntityId }
            : {}),
         ...(table.keyedTable ? { keyedTable: table.keyedTable } : {}),
         ...(await this.joinGraft(q, runnable, variant)),
      };
   }

   /**
    * Past an entry-point gate, a join branch's answer is governed on its
    * variant (route, then govern): the gates written on the variant's query
    * source must be exactly the live entry point's (`sameGateSet`, the rule
    * `govern()` re-proves with), so the author's gate notes survived its
    * `include { *; except: … }`; else `ROW_LEVEL_GATE`. Returns where `govern()`
    * grafts them. Nothing past no gate.
    */
   private async joinGraft(
      q: Parameters<RollupVariantServe["attemptJoin"]>[2],
      runnable: QueryMaterializer,
      variant: CompiledVariant,
   ): Promise<Pick<RollupAnswer, "graftScope">> {
      if (!q.gates) return {};
      if (!variant.modelDef || !variant.materializer || !variant.cacheScope) {
         throw contractSkip();
      }
      const routed = await readPreparedQuery(runnable);
      const model = routed.modelDef ?? variant.modelDef;
      const struct = resolveStructRefSource<{ sourceID?: unknown }>(
         routed.structRef,
         model,
      );
      // The author's source, redeclared in its declaring file: where the
      // governor finds the gate's graft target.
      if (!struct || struct.sourceID !== q.sourceID) throw contractSkip();
      if (!sameGateSet(q.gates, writtenGatesOf(struct, model))) {
         throw contractSkip();
      }
      return {
         graftScope: {
            modelDef: variant.modelDef,
            materializer: variant.materializer,
            cacheScope: variant.cacheScope,
            ...(variant.runtime ? { runtime: variant.runtime } : {}),
         },
      };
   }

   private async attemptOne(
      plan: RollupVariantPlan,
      query: RollupQuery,
      args: Parameters<RollupVariantServe["attempt"]>[0],
   ): Promise<RollupAnswer> {
      const { localName } = query;
      // Past an entry-point gate, only a rollup whose base gate is enforced
      // at read (built for it) is offered.
      if (query.gates && !this.host.rollupGateEnforcedAtRead(plan)) {
         throw contractSkip();
      }
      const shape = sourceShapeDecline(query);
      if (shape) throw shape;
      const measures = new Set(plan.rollupMeasures.map((m) => m.name));
      // An extension's dimensions over the grain alone are re-declared on the
      // variant, and read as grain dimensions here.
      const dimensions = query.extension
         ? extensionDimensions(query.extension, plan, measures)
         : [];
      const grain = queryGrainOf(plan, dimensions);
      // Cheap first, from the caller's own compile: what it groups and filters
      // by must be in the grain, what it aggregates must be stored.
      const read = baseShapeRead(plan, query, measures, grain, (join) =>
         this.grainJoinKeyUniqueness(plan, join, args.pinned),
      );
      if (query.zoned) {
         const zone = zoneDecline(
            plan,
            query.struct,
            query.zoned.usage,
            query.gates,
         );
         if (zone) throw zone;
      }
      // A rollup's re-applied `where:` is written on its base's own variant,
      // in the base's file, where its givens are declared: a query on
      // another source over the base is answered live.
      if (
         (plan.readTimeTerms ?? []).length > 0 &&
         query.sourceID !== plan.baseSourceID
      ) {
         throw new LegDecline(
            "rollup_grain_too_coarse",
            "the query's source extends one whose `where:` reads a given, which only that source's own rollup re-applies",
         );
      }
      // With no table to read (not built, or past its bound), nothing is
      // compiled over it: the same coverage check the table path runs, on the
      // caller's own compile, says whether the rollup covers the query. A
      // missing table declines as covering (and so may refuse the query,
      // model_serving.ts refusingCoveringTable) for each query it covers, one
      // that would not compile over the table included.
      const levels = queryLevelFacts(
         await readPreparedQuery(args.authorRunnable),
      );
      const table = this.tableOf(plan, args.pinned);
      // A gate that reads a stored column no read gives live's values (the
      // bind's, or the read plan's) could not be grafted on the variant: the
      // query answers live rather than being denied, whatever the table's age.
      if (table && query.gates) {
         const unread = gateReadsLeftOut(
            query.gates,
            this.leftOutColumns(plan, table),
         );
         if (unread) {
            throw new LegDecline(
               "rollup_missing_field",
               `the stored rollup cannot answer with live's columns: a gate reads \`${unread}\`, which its table no longer serves`,
            );
         }
      }
      // A database rollup is read through the build manifest: built and
      // fresh only when the manifest holds its entry.
      const databaseTable =
         table?.sourceEntityId !== undefined
            ? args.pinned.compilerManifest.entries[table.sourceEntityId]
                 ?.tableName
            : undefined;
      if (!table || (!table.virtualMap && !databaseTable)) {
         throw (
            coverageDeclineOf(plan, levels, read.declared) ??
            this.noFreshTable(plan, args.pinned, table?.sourceEntityId)
         );
      }
      const variant = await this.compiledVariant(
         plan,
         {
            kind: "base",
            localName,
            sourceID: query.sourceID,
            struct: this.declaredAs(query),
            dimensions,
         },
         table,
         args.pinned,
      );
      if (variant.refusal) throw storedReadSkip(variant.refusal);
      if (!variant.materializer) {
         // The query, or a declaration beside a named query it calls,
         // reads what the rollup does not keep: the query answers live.
         this.warnCompileFailure(
            variant,
            variant.unread
               ? "The saved model over a rollup could not be read; the query is answered live"
               : "A #(rollup) rollup variant did not compile; the query is answered live",
            {
               modelPath: this.host.modelPath(),
               rollup: plan.rollupSourceName,
               error: variant.error,
            },
         );
         throw variant.unread
            ? new LegDecline("rollup_not_served", UNREAD_DETAIL)
            : new LegDecline(
                 "rollup_missing_field",
                 "the query does not compile against the rollup",
              );
      }
      const keyedTable =
         variant.compilerKey && table.sourceEntityId
            ? {
                 tableId: table.sourceEntityId,
                 compilerKey: variant.compilerKey,
              }
            : table.keyedTable;
      const runnable = (
         await surfaceOf(variant.materializer)
      ).loadRestrictedQuery(args.queryString);
      let result;
      try {
         result = await compileFacts(runnable, {
            ...(table.virtualMap ? { virtualMap: table.virtualMap } : {}),
            ...(args.givens ? { givens: args.givens as never } : {}),
            // Explicit even beside a virtualMap: an undefined manifest reads
            // the Runtime's, unfiltered by freshness. A database table filed
            // under a key not its address is substituted under that key.
            buildManifest: table.virtualMap
               ? EMPTY_BUILD_MANIFEST
               : manifestUnderCompilerKey(
                    args.pinned.store.file(args.pinned.compilerManifest),
                    keyedTable,
                 ),
         } as never);
      } catch {
         throw new LegDecline(
            "rollup_missing_field",
            notCompiledDetail(variant),
         );
      }
      const routed = await readPreparedQuery(runnable);
      checkCoverage(plan, queryLevelFacts(routed), read.declared);
      annotatedPathDecline(plan, routed, variant.modelDef);
      // Route, then govern: past an entry-point gate, the gate must be
      // provable on this rollup before it is used, so `govern()`'s re-proof
      // (graft, bind guard, gate-set equality) denies only on a defect.
      if (query.gates) proveGates(plan, query, routed, variant.modelDef);
      proveGivenTerms(query, routed, variant.modelDef);
      // The compiled SQL must read the table, never recompute the rollup.
      const readsTable = result.sqlIncludes(
         (table.virtualMap ? table.quotedPath : databaseTable) ?? "\u0000",
      );
      if (!readsTable) {
         throw new LegDecline(
            "rollup_not_built",
            "the rollup has no fresh table",
         );
      }
      checkSpellings(args.pinned, table.sourceEntityId);
      return {
         runnable,
         rollupSourceName: plan.rollupSourceName,
         rollupBaseSourceID: plan.baseSourceID,
         ...(table.virtualMap ? { virtualMap: table.virtualMap } : {}),
         ...(table.binding ? { binding: table.binding } : {}),
         ...(!table.virtualMap && databaseTable
            ? {
                 databaseTablePath: databaseTable,
                 databaseTableId: table.sourceEntityId,
              }
            : {}),
         ...(!table.virtualMap && keyedTable ? { keyedTable } : {}),
         ...this.graftScopeOf(query, variant, !!args.pinned.snapshot.models),
      };
   }

   /**
    * What the build of `plan`'s table found of its one grain dimension, when
    * that is `keyColumn`: `unknown` when not checked,
    * not built by a run that checked it, or a table bound from a host's
    * manifest.
    */
   private keyUniqueness(
      plan: RollupVariantPlan,
      keyColumn: string | undefined,
      pinned: Pinned,
   ): KeyVerdict {
      if (
         keyColumn === undefined ||
         plan.grainDimensions.length !== 1 ||
         plan.grainDimensions[0] !== keyColumn
      ) {
         return "unknown";
      }
      // The table's content address fixes its grain, so its check is of
      // this key. One altered outside its build is not judged by it.
      const table = this.tableOf(plan, pinned);
      const id = table?.sourceEntityId;
      return verdictOf(
         table?.binding || id === undefined
            ? undefined
            : pinned.snapshot.entries[id]?.keyUniqueness?.unique,
      );
   }

   /**
    * What the build of `plan`'s table found of the key of `join`, a join_one
    * its grain reads (`grainJoinKeyChecks`), over the joined source: checked
    * under the key the join is on now, so a join re-keyed since reads as
    * `unknown`, as does a table no run checked (a host's manifest's) or a
    * check that did not run.
    */
   private grainJoinKeyUniqueness(
      plan: RollupVariantPlan,
      join: string,
      pinned: Pinned,
   ): KeyVerdict {
      const keyColumn = SourceMap.of(this.host.modelDef())
         .joinsOf(plan.baseSourceID)
         .find((j) => j.name === join)?.keyColumn;
      const table = this.tableOf(plan, pinned);
      const id = table?.sourceEntityId;
      if (keyColumn === undefined || table === undefined) return "unknown";
      const checks =
         table.binding || id === undefined
            ? undefined
            : pinned.snapshot.entries[id]?.keyUniqueness?.grainJoinKeys;
      return verdictOf(checks?.[`${join}.${keyColumn}`]);
   }

   /**
    * What the build of `plan`'s table found of the query source's primary key
    * (its parent key check), as the table's contract records it: `unique`
    * when unique and never NULL, `unknown` when not checked.
    */
   private parentKeyUniqueness(
      plan: RollupVariantPlan,
      struct: unknown,
      pinned: Pinned,
   ): KeyVerdict {
      const sourceID = (struct as { sourceID?: unknown } | undefined)?.sourceID;
      const id = this.tableOf(plan, pinned)?.sourceEntityId;
      if (typeof sourceID !== "string" || id === undefined) return "unknown";
      const checks = pinned.snapshot.entries[id]?.keyUniqueness;
      // A check of the key the source declared then, not now, says nothing.
      const key = primaryKeyOf(
         SourceMap.of(this.host.modelDef()).node(sourceID)?.def,
      );
      if (!checkedKeyIs(checks?.parentKeyColumns, sourceID, key)) {
         return "unknown";
      }
      return verdictOf(checks?.parentKeys?.[sourceID]);
   }

   /**
    * The first join_one of the query's source, other than `branchJoin`, that the
    * query reads and whose key a rollup's build found repeated (see
    * {@link keyUniqueness}), or undefined.
    */
   private nonUniqueJoinOneRead(
      struct: unknown,
      branchJoin: string,
      usage: readonly (readonly string[])[],
      pinned: Pinned,
   ): string | undefined {
      const sourceID = (struct as { sourceID?: unknown } | undefined)?.sourceID;
      if (typeof sourceID !== "string") return undefined;
      const byBase = this.plansByBase();
      for (const j of SourceMap.of(this.host.modelDef()).joinsOf(sourceID)) {
         if (
            j.name === branchJoin ||
            j.relationship !== "one" ||
            j.sourceID === undefined ||
            j.keyColumn === undefined ||
            !usage.some((p) => p[0] === j.name)
         ) {
            continue;
         }
         for (const plan of byBase.get(j.sourceID) ?? []) {
            if (this.keyUniqueness(plan, j.keyColumn, pinned) === "repeated") {
               return j.name;
            }
         }
      }
      return undefined;
   }

   /**
    * The rollup has no table to read at the pin: `rollup_stale` when it has
    * one past its freshness bound (an entry bound but left out of the
    * pinned manifest), else
    * `rollup_not_built`.
    */
   private noFreshTable(
      plan: RollupVariantPlan,
      pinned: Pinned,
      sourceEntityId?: string,
   ): LegDecline {
      const sourceID = rollupSourceID(plan);
      const lookup =
         sourceID === undefined
            ? undefined
            : pinned.tableFor(sourceID, "rollup");
      const staleDatabase =
         sourceEntityId !== undefined &&
         Object.hasOwn(pinned.snapshot.entries, sourceEntityId) &&
         !Object.hasOwn(pinned.compilerManifest.entries, sourceEntityId);
      const plannedId =
         sourceEntityId ??
         (sourceID !== undefined
            ? (this.host.catalog()?.planned.get(sourceID)?.sourceEntityId ??
              unaddressedHandle(sourceID))
            : undefined);
      const expiredId = staleDatabase
         ? sourceEntityId
         : lookup?.state === "expired"
           ? lookup.binding.virtualHandle
           : undefined;
      return expiredId !== undefined
         ? new LegDecline(
              "rollup_stale",
              pinned.store.lost(expiredId)
                 ? LOST_DETAIL
                 : "the rollup's table is past its freshness bound",
              // Which table expired: its fallback decides whether the
              // query it would have answered is refused (model_serving.ts).
              { tableIds: [expiredId] },
           )
         : new LegDecline("rollup_not_built", "the rollup has no fresh table", {
              // Its planned table: a `refuse` fallback refuses the query it
              // covers rather than let the base answer live (model_serving.ts).
              // One with no address is held under a handle of its own.
              ...(plannedId !== undefined ? { tableIds: [plannedId] } : {}),
           });
   }

   /** The rollup's planned table at the pin. */
   private tableOf(
      plan: RollupVariantPlan,
      pinned: Pinned,
   ):
      | {
           virtualMap?: VirtualMap;
           quotedPath?: string;
           binding?: Binding;
           sourceEntityId?: string;
           /** A database table filed under a key not its address. */
           keyedTable?: KeyedTable;
           /** A database table's columns the bind left out (`leftOutColumns`). */
           leftOut?: readonly string[];
           /** Its columns' native types, as its build captured them. */
           nativeSchema?: readonly { name: string; type: string }[];
        }
      | undefined {
      const sourceID = rollupSourceID(plan);
      const planned = sourceID
         ? this.host.catalog()?.planned.get(sourceID)
         : undefined;
      if (!planned) return undefined;
      const entry = pinned.snapshot.entries[planned.sourceEntityId];
      const leftOut = entry?.leftOutColumns;
      const native = entry?.nativeSchema?.length
         ? { nativeSchema: entry.nativeSchema }
         : {};
      // Altered outside its build: read through a typed source on its own
      // connection, when the pin reads it at all.
      const held =
         entry &&
         Object.hasOwn(pinned.compilerManifest.entries, planned.sourceEntityId)
            ? heldReadBinding("rollup", planned.sourceEntityId, entry)
            : undefined;
      if (held) {
         return {
            sourceEntityId: planned.sourceEntityId,
            virtualMap: new Map([
               [
                  held.connectionName,
                  new Map([[held.virtualHandle, held.tablePath]]),
               ],
            ]),
            quotedPath: held.tablePath,
            binding: held,
            ...(leftOut?.length ? { leftOut } : {}),
            ...native,
         };
      }
      return {
         sourceEntityId: planned.sourceEntityId,
         ...(planned.compilerKey
            ? {
                 keyedTable: {
                    tableId: planned.sourceEntityId,
                    compilerKey: planned.compilerKey,
                 },
              }
            : {}),
         ...(leftOut?.length ? { leftOut } : {}),
         ...native,
      };
   }

   /** Where a gate is grafted for `query`, which `variant` answers, when it is a model. */
   private graftScopeOf(
      query: RollupQuery,
      { modelDef, cacheScope, materializer, runtime }: CompiledVariant,
      saved: boolean,
   ): { graftScope?: GraftScope } {
      if (!modelDef || !cacheScope || !materializer) return {};
      return {
         graftScope: {
            ...(saved
               ? this.graftedAs(query, modelDef, cacheScope)
               : { modelDef, cacheScope }),
            materializer,
            ...(runtime ? { runtime } : {}),
         },
      };
   }

   /**
    * Where a gate is grafted for a query on `struct`, which its model names
    * `localName`. A saved model holds each name of its source as that one source,
    * and a gate is grafted onto the source that has the ID: here, the one queried
    * alone. The others keep the IDs that the file gives them, for the query's text may
    * name them too.
    */
   private graftedAs(
      { localName, struct }: RollupQuery,
      modelDef: ModelDef,
      cacheScope: string,
   ): { modelDef: ModelDef; cacheScope: string } {
      const byName = this.grafted.get(modelDef) ?? new Map<string, ModelDef>();
      this.grafted.set(modelDef, byName);
      let alone = byName.get(localName);
      if (!alone) {
         const idOf = (def: unknown) => (def as { sourceID?: string }).sourceID;
         const { contents: own = {} } = (this.host.modelDef() ??
            {}) as Partial<ModelDef>;
         const { [localName]: asked, ...others } = modelDef.contents;
         const queried = idOf(asked);
         const contents = Object.fromEntries(
            // The first of an ID is the one that a gate is grafted onto.
            Object.entries({ [localName]: asked, ...others }).map(
               ([name, def]) => {
                  if (idOf(def) !== queried) return [name, def];
                  const sourceID = idOf(
                     name === localName ? struct : own[name],
                  );
                  return [name, { ...def, sourceID }];
               },
            ),
         ) as ModelDef["contents"];
         alone = { ...modelDef, contents };
         byName.set(localName, alone);
      }
      return { modelDef: alone, cacheScope: `${cacheScope}\u0000${localName}` };
   }

   /** Warn once per compiled variant that failed, then log at debug. */
   private warnCompileFailure(
      variant: CompiledVariant,
      message: string,
      fields: Record<string, unknown>,
   ): void {
      if (this.warnedFailures.has(variant)) {
         logger.debug(message, fields);
         return;
      }
      this.warnedFailures.add(variant);
      logger.warn(message, fields);
   }

   /** The query's source as the model holds it: one variant serves every query. */
   private declaredAs({ sourceID, struct }: RollupQuery): object {
      return (
         (SourceMap.of(this.host.modelDef()).node(sourceID)?.def as
            | object
            | undefined) ?? struct
      );
   }

   /**
    * The file declaring the model's named query `queryString` runs
    * (`run: q`, `run: q -> { … }`), by a token scan: a variant leaves it
    * reading the redeclared source.
    */
   private calledQueryURL(queryString: string): string | undefined {
      const call = extractRunQueryCall(queryString);
      if (!call) return undefined;
      const modelDef = this.host.modelDef() as ModelDef | undefined;
      const entry = (
         modelDef?.contents as Record<string, unknown> | undefined
      )?.[call.query] as
         | { type?: unknown; location?: { url?: unknown } }
         | undefined;
      const url = entry?.type === "query" ? entry.location?.url : undefined;
      return typeof url === "string" ? url : undefined;
   }

   /** The model of the rollup that `buildSourceID` names, over `table`, to be saved. */
   async compileOne(
      buildSourceID: string,
      table: { binding?: Binding; leftOut?: readonly string[] },
   ): Promise<CompiledVariant> {
      const modelDef = this.host.modelDef() as ModelDef | undefined;
      const plan = [...this.plansByBase().values()]
         .flat()
         .find((p) => rollupSourceID(p) === buildSourceID);
      if (!plan || !modelDef) return { error: "no such rollup" };
      const otherNames = Object.entries(modelDef.contents).flatMap(
         ([name, def]) =>
            sourceRenamed(def, modelDef) === plan.baseSourceID ? [name] : [],
      );
      const names = [...namesOf(modelDef, plan.baseSourceID), ...otherNames];
      const localName = names[0];
      if (localName === undefined) return { error: "no source reads it" };
      const struct =
         SourceMap.of(modelDef).node(plan.baseSourceID)?.def ??
         modelDef.contents[localName]!;
      const variant = await this.compile(
         plan,
         {
            kind: "base",
            localName,
            sourceID: plan.baseSourceID,
            struct,
            dimensions: [],
            otherNames: new Set(otherNames),
         },
         table,
         undefined,
      );
      for (const name of variant.modelDef ? names : []) {
         carryJoinedFieldAnnotations(variant.modelDef!.contents[name], struct);
      }
      const unreadDetail = this.unreadDetailOf(plan, table);
      return { ...variant, ...(unreadDetail ? { unreadDetail } : {}) };
   }

   private async compiledVariant(
      plan: RollupVariantPlan,
      use: VariantUse,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
      pinned: Pinned,
      calledQueryURL?: string,
   ): Promise<CompiledVariant> {
      const { models } = pinned.snapshot;
      if (models) {
         return this.saved.of(
            models,
            this.host.modelPath(),
            rollupSourceID(plan) ?? "",
            { packagePath: this.packagePath!, config: this.packageConfig! },
         );
      }
      const key = [
         plan.rollupSourceName,
         use.localName,
         use.kind === "join"
            ? `join:${use.branch.join.name}${use.gated ? "\u0000gated" : ""}`
            : "base",
         table.binding
            ? `${table.binding.connectionName}/${table.binding.virtualHandle}`
            : `database${(table.leftOut ?? []).map((c) => `\u0001${c}`).join("")}`,
         // For a join: the file a called named query is declared in, kept on
         // the overlay.
         calledQueryURL ?? "",
      ].join("\u0000");
      return this.compiled.get(
         key,
         (scope) => {
            // One graft cache scope per compile: two variants naming the
            // same source (another rollup, a reload, a compile again after
            // the cache dropped it) never share a grafted materializer.
            const cacheScope = `rollup\u0000${scope}\u0000${key}`;
            const unreadDetail = this.unreadDetailOf(plan, table);
            return reportedVariantCompile("rollup", () =>
               this.compile(plan, use, table, calledQueryURL),
            ).then((v) => {
               // Each path record's fields get the joined fields' notes
               // before any query compiles against the variant, so a query
               // that returns `account.region` returns live's column.
               if (use.kind === "base" && v.modelDef) {
                  carryJoinedFieldAnnotations(
                     (v.modelDef.contents as Record<string, unknown>)[
                        use.localName
                     ],
                     use.struct,
                  );
               }
               return {
                  ...v,
                  cacheScope,
                  ...(unreadDetail ? { unreadDetail } : {}),
               };
            });
         },
         (error) => ({ error }),
      );
   }

   /**
    * Why a stored rollup leaves columns out, for the decline of a query that
    * reads one: the bind's (a database table altered outside its build),
    * else the first its read plan leaves out ({@link storedRollupReads}).
    */
   /**
    * The stored columns a rollup does not declare: the bind's (a database
    * table altered outside its build), and those its read plan leaves out
    * ({@link storedRollupReads}).
    */
   private leftOutColumns(
      plan: RollupVariantPlan,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
   ): string[] {
      return [
         ...(table.leftOut ?? []),
         ...(table.binding
            ? storedRollupReads(
                 plan,
                 table.binding,
                 this.host.modelDef(),
                 declaredRollupColumns(this.host.catalog(), table.binding),
              ).leftOut
            : []),
      ];
   }

   private unreadDetailOf(
      plan: RollupVariantPlan,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
   ): string | undefined {
      if (table.leftOut?.length) {
         return alteredColumnsDetail(table.leftOut);
      }
      if (!table.binding) return undefined;
      return storedRollupReads(
         plan,
         table.binding,
         this.host.modelDef(),
         declaredRollupColumns(this.host.catalog(), table.binding),
      ).refusal;
   }

   private async compile(
      plan: RollupVariantPlan,
      use: VariantUse,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
      calledQueryURL: string | undefined,
   ): Promise<CompiledVariant> {
      const packagePath = this.packagePath;
      const packageConfig = this.packageConfig;
      if (!packagePath || !packageConfig) return { error: "no context" };
      const modelPath = this.host.modelPath();
      const modelFile = compileFile(modelPath);
      const queryModelURL = pathToFileURL(`${modelFile}.rollup.malloy`);
      const reads = table.binding
         ? storedRollupReads(
              plan,
              table.binding,
              this.host.modelDef(),
              declaredRollupColumns(this.host.catalog(), table.binding),
           )
         : undefined;
      const config = packageConfig;
      if (use.kind === "join" && use.gated) {
         return this.compileJoinGated(plan, use, use.gated, {
            packagePath,
            modelPath,
            queryModelURL,
            packageConfig,
            config,
            leftOut: table.leftOut,
            ...(calledQueryURL !== undefined ? { calledQueryURL } : {}),
         });
      }
      if (use.kind === "base") {
         return this.compileWhole(plan, use, table, {
            packagePath,
            packageConfig,
            config,
            modelPath,
            queryModelURL,
            ...(reads ? { reads } : {}),
         });
      }
      const { localName } = use;
      // The package's own files, read only when a file is read.
      const authorFiles = servedPackageFiles(
         packagePath,
         modelPath,
         packageConfig,
         this.host.facts()?.get(COMPILED_TEXTS),
      );
      const overlay = new Map<string, string>();
      // The rollup with its merged measures, then the author's source with
      // the join re-pointed at it.
      const servedName = servedNameOf(plan);
      // Database: import the build source from the declaring model's
      // companion, so the build manifest substitutes its table.
      const declared = parseSourceID(plan.baseSourceID);
      const companion = declared
         ? rollupCompanionURLOf(declared.url)
         : undefined;
      let declaringFile: string | undefined;
      try {
         declaringFile = declared ? fileURLToPath(declared.url) : undefined;
      } catch {
         declaringFile = undefined;
      }
      const text =
         companion && declaringFile
            ? generateRollupBuildFile([plan], path.basename(declaringFile))
            : undefined;
      if (!companion || !text || !declaringFile) {
         return { error: "no companion" };
      }
      overlay.set(companion.href, text);
      // The shared, checked blanking (persist_blanking.ts), read through
      // the package's own reader, as the build companion reads them.
      const blanked = await authorFiles.blanked(this.host.modelDef());
      if (!blanked) return { error: "a `#@` line could not be left out" };
      for (const [url, file] of blanked) overlay.set(url, file);
      // The base's build copy, which the companion imports it from, made as
      // the plan made it, so the build source's SQL (and its table) is one.
      if (readsBuildCopy(plan)) {
         const baseURL = pathToFileURL(declaringFile);
         const made = rollupBuildCopyText(
            blanked.get(overlayKey(baseURL)) ??
               (await authorFiles.readIfAny(baseURL.href)) ??
               "",
            plan,
            (plan.privateGrain ?? []).length > 0,
         );
         if (!("copy" in made)) return { error: made.reason };
         overlay.set(
            pathToFileURL(
               path.join(
                  path.dirname(declaringFile),
                  rollupBuildCopyName(
                     path.basename(declaringFile),
                     plan.baseDeclaredName,
                  ),
               ),
            ).href,
            made.copy,
         );
      }
      // A column the bind left out is not declared, so a query reading it
      // does not compile against the rollup.
      const read = withoutLeftOut(plan, this.host.modelDef(), table.leftOut);
      const declaration = `${databaseRollupSource(read.plan, this.host.modelDef(), servedName, relativeImport(queryModelURL, companion.href), read.dropped)}
${sourceOverRollup(read.plan, use, servedName, "")}`;
      const modelText = queryModelText(
         this.host.modelDef(),
         queryModelURL,
         pathToFileURL(modelFile).href,
         { alias: new Map([[localName, parentAlias(plan)]]) },
         declaration,
      );
      overlay.set(queryModelURL.href, modelText);
      const { materializer, model, runtime } = await servedPackageFiles(
         packagePath,
         modelPath,
         config,
         this.host.facts()?.get(COMPILED_TEXTS),
      ).compile(queryModelURL, overlay);
      // Its model and runtime: where `govern()` grafts the query source's
      // gates when the branch answers past them.
      return {
         materializer,
         modelDef: modelDefOf(model as unknown as { _modelDef: ModelDef }),
         runtime: runtime as unknown as GraftRuntime,
      };
   }

   /**
    * Compile a join branch answered past an entry-point gate: the query
    * source redeclared IN AN OVERLAY OF ITS OWN DECLARING FILE
    * (`declaring_file_variant.ts`), as a base variant is, so it keeps the
    * author's `sourceID` and carries the source's gates as note lines, where
    * `govern()` grafts and proves them:
    *
    *     import { <parent> is flights } from "<the declaring file's copy>"
    *     <the rollup>
    *     #(access_filter) …                    // the source's gates
    *     source: flights is <parent> include { *; except: segments } extend {
    *       join_many: segments is <the rollup> on segments.flight_id = id
    *     }
    *
    * Every other field, join and annotation is the author's, read from the
    * copy, so its rows are the author's rows. The overlay is of the author's
    * files and the rollup is declared over its build source.
    */
   private async compileJoinGated(
      plan: RollupVariantPlan,
      use: Extract<VariantUse, { kind: "join" }>,
      gated: { sourceID: string },
      ctx: {
         packagePath: string;
         packageConfig: ModelConnectionInput;
         config: ModelConnectionInput;
         modelPath: string;
         queryModelURL: URL;
         /** The columns the bind left out. */
         leftOut?: readonly string[];
         /** The file declaring the named query the caller runs. */
         calledQueryURL?: string;
      },
   ): Promise<CompiledVariant> {
      const modelDef = this.host.modelDef() as ModelDef | undefined;
      if (!modelDef) return { error: "no model" };
      const servedName = servedNameOf(plan);
      // A column the bind left out is not declared, so a query reading it
      // does not compile against the rollup.
      const read = withoutLeftOut(plan, modelDef, ctx.leftOut);
      return compileDeclaringFileVariant({
         packagePath: ctx.packagePath,
         modelPath: ctx.modelPath,
         packageConfig: ctx.packageConfig,
         config: ctx.config,
         modelDef,
         compiledTexts: this.host.facts()?.get(COMPILED_TEXTS),
         sourceID: gated.sourceID,
         copySuffix: ROLLUP_AUTHOR_COPY_SUFFIX,
         queryModelURL: ctx.queryModelURL,
         flags: flagLine(modelDef),
         ...(ctx.calledQueryURL !== undefined
            ? { calledQueryURL: ctx.calledQueryURL }
            : {}),
         // The rollup and the author's source the variant includes, seen
         // from the query model too: the build manifest substitutes the
         // rollup's table there, and the governor resolves the source that
         // declared an inherited gate.
         alsoExported: [servedName, parentAlias(plan)],
         declare: async (variant) => {
            const rollup = await databaseRollupInOverlay(plan, read, modelDef, {
               servedName,
               declaringURL: variant.declaringURL,
               copyName: variant.copyName,
               addFile: variant.addFile,
               authorText: variant.authorText,
            });
            if (typeof rollup !== "string") return rollup;
            const parent = parentAlias(plan);
            // malloy-text: databaseRollupSource's declaration, every name through identifier
            const rollupText = rollup;
            // malloy-text: the author's own gate notes, as gateLines writes them for every declaring-file variant
            const gateText = variant.gates;
            // malloy-text: sourceOverRollup (rollup_variant_text.ts), every name through identifier
            const overRollup = sourceOverRollup(
               read.plan,
               { ...use, localName: variant.sourceName },
               servedName,
               "",
            );
            return `import { ${identifier(parent)} is ${identifier(variant.sourceName)} } from ${doubleQuotedString(variant.copyName)}
${rollupText}
${gateText}${overRollup}`;
         },
      });
   }

   /**
    * One variant for every query on the source: with all its views and
    * measures that compile over the rollup, found by leaving out those that do
    * not. The named
    * queries of the author's model read the rollup too, unless something else
    * that model declares cannot.
    */
   private async compileWhole(
      plan: RollupVariantPlan,
      use: BaseUse,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
      ctx: BaseContext,
   ): Promise<CompiledVariant> {
      const unfit = new Set<string>();
      let calledQueryURL: string | undefined = pathToFileURL(
         compileFile(ctx.modelPath),
      ).href;
      // Where a view builds on one that builds on a view left out, Malloy throws
      // and names none of them. Then those that build on none come first.
      let depth = Infinity;
      let shallower: CompiledVariant | undefined;
      for (;;) {
         const { failed, crashed, deepest, ...variant } =
            await this.compileBase(plan, use, table, {
               ...ctx,
               unfit,
               calledQueryURL,
               depth,
            });
         if (failed?.length) {
            for (const name of failed) unfit.add(name);
         } else if (crashed && depth === Infinity) {
            depth = 0;
         } else if (variant.error === undefined && deepest > depth) {
            shallower = variant;
            depth++;
         } else if (variant.error !== undefined && shallower) {
            return shallower;
         } else if (variant.error !== undefined && !crashed && calledQueryURL) {
            calledQueryURL = undefined;
         } else {
            return variant;
         }
      }
   }

   /**
    * Compile a base variant: the query's run target redeclared over the
    * rollup in an overlay of ITS OWN DECLARING FILE
    * (`declaring_file_variant.ts`), so it keeps the author's `sourceID` and
    * carries the run target's gates as note lines, which `govern()` grafts
    * and proves on the variant when the router lets it past an
    * entry-point gate. A database rollup's build source is imported from
    * the companion beside its base's declaring file, generated over the copy
    * of that file when it is the overlaid one, so its build SQL (and so its
    * address) is the build plan's.
    */
   private async compileBase(
      plan: RollupVariantPlan,
      use: BaseUse,
      table: NonNullable<ReturnType<RollupVariantServe["tableOf"]>>,
      ctx: BaseContext & {
         /** The views and measures to leave out. */
         unfit: ReadonlySet<string>;
         /** The file whose named queries read the rollup. */
         calledQueryURL?: string;
         /** How many views deep a view may build on others. */
         depth: number;
      },
   ): Promise<
      CompiledVariant & {
         /** The views and measures that do not compile, or not as they did. */
         failed?: string[];
         /** The compiler threw something that is no error of the text. */
         crashed?: boolean;
         /** How deep the views build on others, were all declared. */
         deepest: number;
      }
   > {
      const modelDef = this.host.modelDef() as ModelDef | undefined;
      if (!modelDef) return { error: "no model", deepest: 0 };
      const servedName = servedNameOf(plan);
      const base = parseSourceID(plan.baseSourceID);
      const companion = base ? rollupCompanionURLOf(base.url) : undefined;
      /** What the variant declares by name, with its lines in the declaration. */
      let declared: DeclaredField[] = [];
      let deepest = 0;
      const compiled = await compileDeclaringFileVariant({
         packagePath: ctx.packagePath,
         modelPath: ctx.modelPath,
         packageConfig: ctx.packageConfig,
         config: ctx.config,
         modelDef,
         compiledTexts: this.host.facts()?.get(COMPILED_TEXTS),
         sourceID: use.sourceID,
         ...(use.otherNames && { otherNames: use.otherNames }),
         copySuffix: ROLLUP_AUTHOR_COPY_SUFFIX,
         queryModelURL: ctx.queryModelURL,
         flags: flagLine(modelDef),
         ...(ctx.calledQueryURL !== undefined
            ? { calledQueryURL: ctx.calledQueryURL }
            : {}),
         declare: async ({
            gates,
            sourceName,
            copyName,
            declaringURL,
            addFile,
            authorText,
         }) => {
            // What the run target adds over the rollup's fields: an
            // extension's dimensions over the grain, its measures over the
            // stored ones, and its views, as the author wrote them.
            // A stored column the bind left out, or no read gives live's
            // values, is not declared, so a query reading it does not
            // compile against the rollup.
            const read = withoutLeftOut(plan, modelDef, [
               ...(table.leftOut ?? []),
               ...(ctx.reads?.leftOut ?? []),
            ]);
            const added = await variantAdditions(
               use,
               (url) => this.readAuthorText(ctx, url),
               new Set(read.plan.rollupMeasures.map((m) => m.name)),
               ctx,
            );
            deepest = added.deepest;
            const placed = (declaration: string) => {
               const above = lineBreaksIn(
                  declaration.slice(0, declaration.lastIndexOf(added.text)),
               );
               declared = added.declared.map(({ first, last, ...field }) => ({
                  ...field,
                  first: first + above,
                  last: last + above,
               }));
               return declaration;
            };
            const over = sourceOverRollup(
               read.plan,
               { ...use, localName: sourceName },
               servedName,
               added.text,
            );
            if (table.binding && ctx.reads) {
               const stored = storedRollupDeclaration(
                  read.plan,
                  table.binding,
                  ctx.reads,
                  servedName,
                  modelDef,
                  read.dropped,
               );
               return placed(`${stored}
${gates}${over}`);
            }
            // Database: the build source from the base's companion, so the
            // build manifest substitutes its table.
            let baseFile: string | undefined;
            try {
               baseFile = base ? fileURLToPath(base.url) : undefined;
            } catch {
               baseFile = undefined;
            }
            if (!companion || !baseFile) return { error: "no companion" };
            const overlaid =
               overlayKey(pathToFileURL(baseFile)) === overlayKey(declaringURL);
            const importPath = overlaid ? copyName : path.basename(baseFile);
            const text = generateRollupBuildFile([plan], importPath);
            if (!text) return { error: "no companion" };
            addFile(companion, text);
            // The base's build copy, made as the plan made it, so the build
            // source's SQL (and so its table) is the plan's.
            if (readsBuildCopy(plan)) {
               const made = rollupBuildCopyText(
                  (await authorText(pathToFileURL(baseFile))) ?? "",
                  plan,
                  (plan.privateGrain ?? []).length > 0,
               );
               if (!("copy" in made)) return { error: made.reason };
               addFile(
                  pathToFileURL(
                     path.join(
                        path.dirname(baseFile),
                        rollupBuildCopyName(importPath, plan.baseDeclaredName),
                     ),
                  ),
                  made.copy,
               );
            }
            return placed(`${databaseRollupSource(read.plan, modelDef, servedName, relativeImport(declaringURL, companion.href), read.dropped)}
${gates}${over}`);
         },
      }).catch((error: unknown) => ({
         crash: error instanceof Error ? error.message : String(error),
      }));
      if ("crash" in compiled) {
         return { error: compiled.crash, crashed: true, deepest };
      }
      const { errorLines, ...variant } = compiled;
      if (errorLines) {
         const at = errorLines.map((line) =>
            declared.find((d) => d.first <= line && line <= d.last),
         );
         return {
            ...variant,
            deepest,
            failed: at.flatMap((d) => (d ? [d.name] : [])),
         };
      }
      if (variant.error !== undefined) return { ...variant, deepest };
      // Each view read back from the author's file must compile to the view
      // the author's model holds: the file may have changed since it
      // compiled (an edit not yet reloaded), and the variant would then
      // answer a query the caller did not run.
      const variantDef = variant.modelDef?.contents?.[use.localName];
      const changed = declared.filter(({ name, kind }) => {
         if (kind !== "view") return false;
         const theirs = turtleNamed(use.struct, name);
         const ours = turtleNamed(variantDef, name);
         return (
            !theirs ||
            !ours ||
            pipelineSignature(theirs.pipeline) !==
               pipelineSignature(ours.pipeline)
         );
      });
      return changed.length > 0
         ? {
              error: "a view does not read back as the model compiled it",
              deepest,
              failed: changed.map(({ name }) => name),
           }
         : { ...variant, deepest };
   }

   /** A file of the author's package, read through the package's own reader. */
   private async readAuthorText(
      ctx: {
         packagePath: string;
         packageConfig: ModelConnectionInput;
         modelPath: string;
      },
      url: string,
   ): Promise<string | undefined> {
      try {
         return await servedPackageFiles(
            ctx.packagePath,
            ctx.modelPath,
            ctx.packageConfig,
            this.host.facts()?.get(COMPILED_TEXTS),
         ).read(url);
      } catch {
         return undefined;
      }
   }
}

/**
 * A database rollup's declaration in a declaring-file overlay: its build
 * source imported from the companion beside its base's declaring file (added
 * to the overlay, generated over the copy of that file when it is the
 * overlaid one), so its build SQL, and so its address and table, are the
 * build plan's, and the build manifest substitutes its table.
 */
async function databaseRollupInOverlay(
   plan: RollupVariantPlan,
   /** The plan as read: its left-out columns dropped (`withoutLeftOut`). */
   read: { plan: RollupVariantPlan; dropped: readonly string[] },
   modelDef: ModelDef,
   ctx: {
      servedName: string;
      declaringURL: URL;
      copyName: string;
      addFile(url: URL, text: string): void;
      authorText(url: URL): Promise<string | undefined>;
   },
): Promise<string | { error: string }> {
   const { declaringURL, copyName, addFile, authorText } = ctx;
   const base = parseSourceID(plan.baseSourceID);
   const companion = base ? rollupCompanionURLOf(base.url) : undefined;
   let baseFile: string | undefined;
   try {
      baseFile = base ? fileURLToPath(base.url) : undefined;
   } catch {
      baseFile = undefined;
   }
   if (!companion || !baseFile) return { error: "no companion" };
   const overlaid =
      overlayKey(pathToFileURL(baseFile)) === overlayKey(declaringURL);
   const importPath = overlaid ? copyName : path.basename(baseFile);
   const text = generateRollupBuildFile([plan], importPath);
   if (!text) return { error: "no companion" };
   addFile(companion, text);
   // The base's build copy, made as the plan made it, so the build source's
   // SQL (and so its table) is the plan's.
   if (readsBuildCopy(plan)) {
      const made = rollupBuildCopyText(
         (await authorText(pathToFileURL(baseFile))) ?? "",
         plan,
         (plan.privateGrain ?? []).length > 0,
      );
      if (!("copy" in made)) return { error: made.reason };
      addFile(
         pathToFileURL(
            path.join(
               path.dirname(baseFile),
               rollupBuildCopyName(importPath, plan.baseDeclaredName),
            ),
         ),
         made.copy,
      );
   }
   return databaseRollupSource(
      read.plan,
      modelDef,
      ctx.servedName,
      relativeImport(declaringURL, companion.href),
      read.dropped,
   );
}

/** The view `name` of a compiled source, if it declares one. */
function turtleNamed(
   struct: unknown,
   name: string,
): { pipeline?: unknown } | undefined {
   const fields = (struct as { fields?: unknown[] } | undefined)?.fields;
   if (!Array.isArray(fields)) return undefined;
   return (fields as { type?: unknown; name?: unknown; as?: unknown }[]).find(
      (f) => f.type === "turtle" && activeName(f) === name,
   ) as { pipeline?: unknown } | undefined;
}

/**
 * What a compiled pipeline records of its context rather than of the query:
 * where it was written, the notes its fields inherit, and the result's shape
 * over the source it ran on (a stored column's connection and number type).
 */
const PIPELINE_CONTEXT_KEYS = new Set([
   "location",
   "at",
   "referencedAt",
   "annotations",
   "outputStruct",
]);

/**
 * A view's compiled pipeline without where it was written: the same view
 * text compiled in two models differs only in its locations.
 */
function pipelineSignature(pipeline: unknown): string {
   return JSON.stringify(pipeline, (key, value) =>
      PIPELINE_CONTEXT_KEYS.has(key) ? undefined : value,
   );
}

/**
 * Why a query on a source cannot read the rollups of `baseDef`, the source
 * they aggregate, because the source, or any source between it and the base
 * (`structs`, the query's own first), invokes the base with other arguments
 * (`segs(k is 'q')`, `source: segq is segs(k is 'q') extend { … }`, or an
 * extension or rename of `segq` at any depth), or undefined. `structs`
 * undefined, a chain that could not be read, declines too. The rollups were
 * built over the base as declared. Any other argument reads other rows, as a
 * `where:` does (`checkExtension`), so `GRAIN_TOO_COARSE`. The served copy
 * applies the same rule (`argumentsBoundOver`).
 */
function boundArgumentsDecline(
   structs: readonly unknown[] | undefined,
   baseDef: unknown,
   baseName: string,
): LegDecline | undefined {
   const bound = structs && argumentsBoundOver(structs, baseDef);
   if (bound?.length === 0) return undefined;
   const params = bound ? ` (${bound.map(backtickedName).join(", ")})` : "";
   return new LegDecline(
      "rollup_grain_too_coarse",
      `the query's source invokes \`${baseName}\` with arguments${params}, ` +
         `and its rollup was built over \`${baseName}\` as declared, at its ` +
         "default arguments, so its rows are not the rows the query reads; " +
         "the query answers live. Query the source without the arguments to " +
         "read its rollup",
      { shapeCheck: true },
   );
}

/**
 * What an extension adds over the base its rollups aggregate, or a
 * {@link LegDecline} when that is more than fields: a `where:` of its own
 * (its rows are not the base's, `GRAIN_TOO_COARSE`), or a `timezone:` of its
 * own (`TIME_ZONE`). A gate of its own never reaches here: the router skips
 * the leg for a gated entry point (`ROW_LEVEL_GATE`).
 */
function checkExtension(struct: object, baseDef: unknown): SourceDelta {
   const delta = sourceDelta(struct, baseDef);
   if (delta.addsFilter) {
      throw new LegDecline(
         "rollup_grain_too_coarse",
         "the query's source filters its rows (`where:`) beyond the source the rollup aggregates",
         { shapeCheck: true },
      );
   }
   if (recordedTimezoneOf(struct) !== recordedTimezoneOf(baseDef)) {
      throw new LegDecline(
         "rollup_time_zone",
         "the query's source sets its own time zone, and the rollup was built in its base's",
         { shapeCheck: true },
      );
   }
   return delta;
}

/**
 * The extension's own dimensions the variant re-declares for `plan`: each
 * public scalar dimension it adds whose expression reads only the rollup's
 * grain dimensions and dimensions already taken, in an order where
 * each follows what it reads. Anything else it adds (a measure, a join, a
 * dimension over a field the rollup lacks) is not declared, so a query that
 * reads it does not compile against the variant (`MISSING_FIELD`) or fails
 * the grain check first. A grain dimension or stored measure the extension
 * holds differently from its base (a `rename:` onto its name) declines the
 * rollup: the variant's field would not be the one the query reads.
 */
function extensionDimensions(
   extension: NonNullable<RollupQuery["extension"]>,
   plan: RollupVariantPlan,
   measures: ReadonlySet<string>,
): ExtensionDimension[] {
   const delta = extension.delta;
   if (!delta) return [];
   const grain = new Set(plan.grainDimensions);
   // Any name the extension binds to another field, not only a grain
   // dimension or stored measure: those read their base's fields by name, so
   // `rename: reg is region; dimension: region is 'east'` changes what a
   // stored `amount.sum() { where: region = 'east' }` reads on the extension,
   // while the rollup stores it as the base defines it.
   const clash =
      delta.changed.find((n) => grain.has(n) || measures.has(n)) ??
      delta.changed[0];
   if (clash !== undefined) {
      throw new LegDecline(
         "rollup_missing_field",
         `the query's source redefines \`${clash}\`, which the rollup's fields read as its base defines it`,
         { shapeCheck: true },
      );
   }
   interface AddedField {
      name?: unknown;
      as?: unknown;
      type?: unknown;
      join?: unknown;
      code?: unknown;
      expressionType?: unknown;
      accessModifier?: unknown;
      annotations?: Parameters<typeof viewNoteTexts>[0];
      e?: unknown;
   }
   const candidates = (delta.added as AddedField[]).filter(
      (f) =>
         f.type !== "turtle" &&
         f.join === undefined &&
         typeof f.code === "string" &&
         // Raw SQL names columns the compiler records no read of.
         !readsRawSql(f.e) &&
         (f.expressionType === undefined || f.expressionType === "scalar") &&
         (f.accessModifier == null || f.accessModifier === "public"),
   );
   const known = new Set(grain);
   const out: ExtensionDimension[] = [];
   for (let grew = true; grew; ) {
      grew = false;
      for (const f of candidates) {
         const name =
            typeof f.as === "string"
               ? f.as
               : typeof f.name === "string"
                 ? f.name
                 : undefined;
         if (name === undefined || known.has(name)) continue;
         const reads = fieldNameReads(f);
         if (!reads || !reads.every((r) => known.has(r))) continue;
         known.add(name);
         out.push({
            name,
            code: f.code as string,
            notes: viewNoteTexts(f.annotations),
         });
         grew = true;
      }
   }
   return out;
}

/**
 * The measures of `struct` a rollup storing `stored` reproduces exactly
 * without a `#(rollup)` line of their own, by name, each after those it reads:
 * a public measure whose expression reads only stored measures and measures
 * already taken (`avg is total / nullif(n, 0)`, `twice is avg * 2`), with no
 * aggregate of its own (`total / count()` would count the rollup's rows), no
 * raw SQL, and an aggregate expression type (an `all()` or `exclude()` makes
 * it an ungrouped one). Each stored measure is its merge on
 * the rollup, so the expression over them gives live's value, as the same
 * expression written in the query does. Anything else is not declared, and a
 * query that reads it declines (`MISSING_FIELD`).
 */
function derivedMeasures(
   struct: object,
   stored: ReadonlySet<string>,
   /** Measures to leave out, with each that reads one. */
   unfit: ReadonlySet<string> = new Set(),
): Map<string, DerivedMeasure> {
   interface MeasureField {
      name?: unknown;
      as?: unknown;
      type?: unknown;
      join?: unknown;
      code?: unknown;
      expressionType?: unknown;
      accessModifier?: unknown;
      annotations?: Parameters<typeof viewNoteTexts>[0];
      e?: unknown;
   }
   const fields = ((struct as { fields?: unknown[] }).fields ??
      []) as MeasureField[];
   const candidates = fields.filter(
      (f) =>
         f.type !== "turtle" &&
         f.join === undefined &&
         typeof f.code === "string" &&
         f.expressionType === "aggregate" &&
         (f.accessModifier == null || f.accessModifier === "public") &&
         !readsRawSql(f.e) &&
         !computesAggregate(f.e),
   );
   const out = new Map<string, DerivedMeasure>();
   for (let grew = true; grew; ) {
      grew = false;
      for (const f of candidates) {
         const name =
            typeof f.as === "string"
               ? f.as
               : typeof f.name === "string"
                 ? f.name
                 : undefined;
         if (name === undefined || unfit.has(name)) continue;
         if (stored.has(name) || out.has(name)) continue;
         const reads = fieldNameReads(f);
         if (!reads || reads.length === 0) continue;
         if (!reads.every((r) => stored.has(r) || out.has(r))) continue;
         out.set(name, {
            name,
            code: f.code as string,
            notes: viewNoteTexts(f.annotations),
            derived: reads.filter((r) => out.has(r)),
            stored: [
               ...new Set(
                  reads.flatMap((r) =>
                     stored.has(r) ? [r] : (out.get(r)?.stored ?? []),
                  ),
               ),
            ],
         });
         grew = true;
      }
   }
   return out;
}

/**
 * {@link baseShapeDecline} over the query's shape with each derived measure
 * it names read as the stored measures it reads ({@link derivedRead}), as the
 * same expression written in the query is; throws the decline, else returns
 * the derived measures the variant declares.
 */
function baseShapeRead(
   plan: RollupVariantPlan,
   query: Pick<RollupQuery, "shape" | "struct">,
   measures: ReadonlySet<string>,
   grain: ReadonlySet<string>,
   keyVerdict: (join: string) => KeyVerdict,
): { declared: DerivedMeasure[] } {
   const read = derivedRead(
      query.shape,
      derivedMeasures(query.struct, measures),
   );
   const skip = baseShapeDecline(plan, read.shape, grain, measures, keyVerdict);
   if (skip) throw skip;
   return { declared: read.declared };
}

/**
 * The query's shape with each derived measure it names read as the stored
 * measures it reads, so the grain and coverage checks hold it to them; and
 * the derived measures the variant declares for it, each after those it
 * reads (a query that names none declares none, and compiles the variant it
 * compiled before derived measures were read).
 */
function derivedRead<
   S extends {
      groupedBy: string[];
      filteredBy: string[];
      measures: string[];
   },
>(
   shape: S,
   derived: ReadonlyMap<string, DerivedMeasure>,
): { shape: S; declared: DerivedMeasure[] } {
   if (derived.size === 0) return { shape, declared: [] };
   const named = new Set<string>();
   const expand = (list: readonly string[]) => [
      ...new Set(
         list.flatMap((n) => {
            const d = derived.get(n);
            if (!d) return [n];
            named.add(n);
            return d.stored;
         }),
      ),
   ];
   const expanded = {
      ...shape,
      groupedBy: expand(shape.groupedBy),
      filteredBy: expand(shape.filteredBy),
      measures: expand(shape.measures),
   };
   const needed = new Set<string>();
   const need = (n: string) => {
      if (needed.has(n)) return;
      needed.add(n);
      for (const r of derived.get(n)?.derived ?? []) need(r);
   };
   for (const n of named) need(n);
   return {
      shape: expanded,
      declared: [...derived.values()].filter((d) => needed.has(d.name)),
   };
}

/** What a variant declares by name, with its lines in the declaration. */
interface DeclaredField {
   name: string;
   kind: "measure" | "view";
   first: number;
   last: number;
}

type BaseUse = Extract<VariantUse, { kind: "base" }>;

interface BaseContext {
   packagePath: string;
   packageConfig: ModelConnectionInput;
   config: ModelConnectionInput;
   modelPath: string;
   queryModelURL: URL;
   /** A held rollup's stored reads ({@link storedRollupReads}). */
   reads?: StoredRollupReads;
}

/**
 * The ` extend { … }` that declares on the variant what the target adds to the
 * rollup's fields (empty when there is nothing): an extension's dimensions, each
 * measure that is computed from stored ones ({@link derivedMeasures}), and every
 * public view, but those in `unfit` and those that build on others deeper than
 * `depth`. Each view is its definition as the author
 * wrote it, read at its compiled location ({@link definitionTextAt}), so the
 * view's own query is what compiles against the rollup and what coverage reads;
 * one that does not read back as its own definition is left out. A view defined
 * over another (`view: a is b + { … }`, a refinement, at any depth) names it in
 * its text, so each view of the source its definition names is declared before
 * it: the compiled pipeline holds `b` expanded, without its name. Every view
 * declared is held to the compiled-pipeline check in
 * {@link RollupVariantServe.compileBase}.
 */
async function variantAdditions(
   target: VariantTarget,
   readText: (url: string) => Promise<string | undefined>,
   /** The stored measures the variant declares (none left out). */
   stored: ReadonlySet<string>,
   { unfit, depth: allowed }: { unfit: ReadonlySet<string>; depth: number },
): Promise<{ text: string; declared: DeclaredField[]; deepest: number }> {
   const lines: string[] = [];
   const declared: DeclaredField[] = [];
   const add = (name: string, kind: DeclaredField["kind"], text: string[]) => {
      // The first line stands behind ` extend {`.
      const first = lineBreaksIn(lines.join("\n")) + (lines.length > 0 ? 2 : 1);
      // malloy-text: a field's notes, the author's own single lines with `#@` left out (viewNoteTexts), then its declaration, marked where it is written
      lines.push(...text);
      declared.push({
         name,
         kind,
         first,
         last: lineBreaksIn(lines.join("\n")) + 1,
      });
   };
   for (const d of target.dimensions) {
      // malloy-text: the author's own notes on the field, single lines, `#@` left out (viewNoteTexts)
      const notes = d.notes.map((n) => `  ${n}`);
      lines.push(...notes);
      // malloy-text: the compiler's record of the author's own expression, over names the variant declares
      const expression = d.code;
      lines.push(`  dimension: ${identifier(d.name)} is ${expression}`);
   }
   // A measure over a stored measure the table left out is not declared, so
   // only a query reading it fails to compile (`MISSING_FIELD`).
   for (const m of derivedMeasures(target.struct, stored, unfit).values()) {
      const notes = m.notes.map((n) => `  ${n}`);
      // malloy-text: the compiler's record of the author's own expression, over measures the variant declares
      const expression = m.code;
      const text = `  measure: ${identifier(m.name)} is ${expression}`;
      add(m.name, "measure", [...notes, text]);
   }
   const fields = ((target.struct as { fields?: unknown[] }).fields ?? []) as {
      type?: unknown;
      name?: unknown;
      as?: unknown;
      accessModifier?: unknown;
      location?: { url?: unknown; range?: TextRange };
      annotations?: Parameters<typeof viewNoteTexts>[0];
   }[];
   const turtles = new Map<string, (typeof fields)[number]>();
   for (const f of fields) {
      const name = fieldNameOf(f);
      if (f.type === "turtle" && name !== undefined) turtles.set(name, f);
   }
   /** How many views deep each view read so far builds on others. */
   const depths = new Map<string, number>();
   const undeclarable = new Set<string>();
   const open = new Set<string>();
   // Each view after the views its definition names, so each is declared
   // before a view refines it. Undefined: it cannot be declared.
   const declare = async (view: string): Promise<number | undefined> => {
      const known = depths.get(view);
      if (known !== undefined) return known;
      if (undeclarable.has(view) || open.has(view) || open.size > 64) {
         return undefined;
      }
      open.add(view);
      const depth = await declareOnce(view);
      open.delete(view);
      if (depth === undefined) undeclarable.add(view);
      else depths.set(view, depth);
      return depth;
   };
   const declareOnce = async (view: string): Promise<number | undefined> => {
      const field = turtles.get(view);
      const url = field?.location?.url;
      const range = field?.location?.range;
      const text = typeof url === "string" ? await readText(url) : undefined;
      // malloy-text: the author's own view definition, read whole at its compiled location (definitionTextAt checks its name and brackets)
      const definition =
         text !== undefined && range
            ? definitionTextAt(text, range, view)
            : undefined;
      if (definition === undefined) return undefined;
      let depth = 0;
      for (const name of malloyIdentifiers(definition)) {
         // One that is left out may be no more than a field of that name: the
         // compile tells.
         if (name === view || !turtles.has(name) || unfit.has(name)) continue;
         const below = await declare(name);
         if (below === undefined) return undefined;
         depth = Math.max(depth, below + 1);
      }
      if (depth > allowed) return depth;
      const notes = viewNoteTexts(field?.annotations).map((n) => `  ${n}`);
      add(view, "view", [...notes, `  view: ${definition}`]);
      return depth;
   };
   for (const [view, { accessModifier }] of turtles) {
      if (accessModifier != null && accessModifier !== "public") continue;
      if (!unfit.has(view)) await declare(view);
   }
   // malloy-text: each line above is a name through identifier, or the author's own text marked where it is read
   const text = lines.length > 0 ? ` extend {\n${lines.join("\n")}\n}` : "";
   return { text, declared, deepest: Math.max(0, ...depths.values()) };
}

/**
 * A database rollup read without the stored columns the bind left out
 * (`leftOutColumns`: altered outside a build, and no faithful cast reads
 * them as declared), as the served copy leaves such a column out: each
 * merged measure with a left-out partial is not declared, and its partials
 * and each left-out grain column are dropped (`dropped`), so only a query
 * that reads one fails to compile against the rollup and answers live. The build source is still
 * the plan's own, so its table's address does not move.
 */
/** The name a variant declares its rollup under. */
function servedNameOf(plan: RollupVariantPlan): string {
   return `${plan.rollupSourceName}__served`;
}

function withoutLeftOut(
   plan: RollupVariantPlan,
   modelDef: unknown,
   leftOut: readonly string[] | undefined,
): { plan: RollupVariantPlan; dropped: string[] } {
   if (!leftOut?.length) return { plan, dropped: [] };
   const out = new Set(leftOut.map((c) => c.toLowerCase()));
   const gone = (c: string) => out.has(c.toLowerCase());
   const kept = plan.rollupMeasures.filter(
      (m) => !m.partials.some((p) => gone(p.column)),
   );
   // Every partial of a measure not declared is dropped too: no longer one
   // of the rollup's internal columns, it would otherwise be public.
   const dropped = [
      ...grainColumns(plan, modelDef)
         .map((g) => g.name)
         .filter(gone),
      ...plan.rollupMeasures
         .filter((m) => !kept.includes(m))
         .flatMap((m) => m.partials.map((p) => p.column)),
   ];
   return {
      plan: {
         ...plan,
         rollupMeasures: kept,
         ...(plan.internalGrain
            ? { internalGrain: plan.internalGrain.filter((g) => !gone(g)) }
            : {}),
         ...(plan.privateGrain
            ? { privateGrain: plan.privateGrain.filter((g) => !gone(g)) }
            : {}),
         ...(plan.pathColumns
            ? { pathColumns: plan.pathColumns.filter((p) => !gone(p.column)) }
            : {}),
      },
      dropped,
   };
}

/**
 * Why a query that did not compile against a rollup declines: a stored
 * rollup declares none of the columns no read gives live's values, so a
 * query reading one lands here.
 */
function notCompiledDetail(
   variant: Pick<CompiledVariant, "unreadDetail">,
): string {
   return variant.unreadDetail
      ? `the stored rollup cannot answer with live's columns: ${variant.unreadDetail}`
      : "the query does not compile against the rollup";
}

/** The rollup's own `sourceID`, as its build companion declares it. */
function rollupSourceID(plan: RollupVariantPlan): string | undefined {
   const declared = parseSourceID(plan.baseSourceID);
   const companion = declared ? rollupCompanionURLOf(declared.url) : undefined;
   return companion
      ? mkSourceID(plan.rollupSourceName, companion.href)
      : undefined;
}

/**
 * How a rollup's columns read as live's once its table was altered outside
 * its build, each one that cannot left out, so only a query reading it
 * answers live:
 *
 * - a grain column whose dimension live types `timestamptz`, stored with its
 *   zone, is declared `timestamptz` (a `type:` would declare the stored
 *   type's `timestamp`);
 * - a column stored as another type than its build source declares (a grain
 *   dimension or any partial, whatever expression it aggregates) is read
 *   through a faithful cast ({@link storedColumnReadPlan}), or is the
 *   refusal;
 * - a big integer (a grain dimension, or the partial of a measure live types
 *   as a `bigint` number) is read through its native type
 *   ({@link storedColumnReadPlan}): a `type:` declares it only as a `number`,
 *   which Malloy reads through a JavaScript number and rounds above 2^53.
 *   One stored where no cast reads it exactly (a float, its digits already
 *   lost) is the refusal.
 */
function storedRollupReads(
   plan: RollupVariantPlan,
   binding: Pick<Binding, "schema" | "nativeSchema">,
   modelDef: unknown,
   /**
    * The columns the rollup's build source declares, by name: the type each
    * stored column must serve as (`storedColumnReadPlan` reads the same).
    */
   declared: ReadonlyMap<string, string>,
): StoredRollupReads {
   const base = SourceMap.of(modelDef).node(plan.baseSourceID)?.def as
      | {
           dialect?: unknown;
           fields?: { name?: unknown; as?: unknown; type?: unknown }[];
        }
      | undefined;
   const fields = new Map((base?.fields ?? []).map((f) => [activeName(f), f]));
   // Matched as the served copy matches, by a unique case fold too: a
   // warehouse that folded the build's quoted aliases.
   const grain = grainColumns(plan, modelDef);
   const stored = new Map(
      canonicalStoredSchema(binding.schema, [
         ...grain.map((g) => g.name),
         ...plan.rollupMeasures.flatMap((m) => m.partials.map((p) => p.column)),
      ]).map((c) => [c.name, c]),
   );
   const columns: StoredRollupReads["columns"] = [];
   const casts = new Map<string, ColumnCast>();
   const leftOut: string[] = [];
   let refusal: string | undefined;
   // Read where it was built, each big integer through the type its catalog
   // names.
   const site = {
      database: true,
      nativeTypeOf: nativeTypeLookup(binding.nativeSchema),
   };
   const read = (
      column: StoredRollupReads["columns"][number],
      fieldName: string,
      /** The type live gives the column, when it is checked; "" when not. */
      liveType: string,
   ): string | undefined => {
      const storedColumn = stored.get(column.name);
      const field = fields.get(fieldName);
      if (storedColumn) {
         const plan = storedColumnReadPlan(
            [storedColumn],
            [{ name: column.name, type: liveType, field }],
            {
               dialect: base?.dialect,
               queryTimezone: queryTimezoneOf(base),
               ...site,
            },
         );
         // A column whose stored type drifted from live's, with no faithful
         // cast to read it back: never read as its stored type.
         const [drifted] = plan.leftOut;
         if (drifted) {
            return `the stored \`${fieldName}\` (${drifted.storedType}) cannot be read as live's ${drifted.declaredType}`;
         }
         const [lost] = plan.refusals;
         if (lost) {
            return `the stored \`${fieldName}\` (${lost.storedType}) cannot hold live's integer exactly`;
         }
         const [read] = plan.casts;
         if (read) {
            casts.set(
               column.name,
               read.native
                  ? { nativeCast: read.castTo }
                  : { castTo: read.castTo === "BOOLEAN" ? "BOOLEAN" : "DATE" },
            );
         }
         if (
            column.kind === "dimension" &&
            field?.type === "timestamptz" &&
            isZonedTimestamp(storedColumn.type)
         ) {
            column = { ...column, timestamptz: true };
         }
      }
      columns.push(column);
      return undefined;
   };
   const leave = (column: string, why: string) => {
      leftOut.push(column);
      refusal ??= why;
   };
   for (const g of grain) {
      const why = read(
         { ...g, kind: "dimension" },
         g.name,
         declared.get(g.name) ?? "",
      );
      if (why) leave(g.name, why);
   }
   for (const m of plan.rollupMeasures) {
      for (const p of m.partials) {
         const why =
            partialTypeRefusal(p, stored.get(p.column), m.name) ??
            read(
               { name: p.column, notes: [], kind: "measure" },
               m.name,
               declared.get(p.column) ?? "",
            );
         if (why) leave(p.column, why);
      }
   }
   return { columns, casts, leftOut, ...(refusal ? { refusal } : {}) };
}

/**
 * A held rollup's declared columns: its build source's, from the
 * package's plan, matched by the table's content address (and its sourceID
 * where several share it). Empty when the plan is not known: no column is
 * then checked but a big integer's, as before.
 */
function declaredRollupColumns(
   catalog: MaterializedTableCatalog | undefined,
   binding: Pick<Binding, "virtualHandle" | "sourceIDs">,
): ReadonlyMap<string, string> {
   const atAddress = [...(catalog?.planned.values() ?? [])].filter(
      (t) => t.sourceEntityId === binding.virtualHandle,
   );
   const table =
      atAddress.find((t) => binding.sourceIDs?.includes(t.sourceID)) ??
      atAddress[0];
   return new Map((table?.columns ?? []).map((c) => [c.name, c.type]));
}

/**
 * Why a `sum`, `count` or distinct count partial stored as a non-numeric type cannot merge,
 * or undefined. A `min` or `max` partial takes its argument's type, which
 * {@link storedRollupReads} checks against the build source's declared one.
 */
function partialTypeRefusal(
   partial: RollupVariantPlan["rollupMeasures"][number]["partials"][number],
   storedColumn: { type: string } | undefined,
   measureName: string,
): string | undefined {
   const aggregate = partial.leaf.aggregate;
   if (
      !storedColumn ||
      (aggregate !== "sum" &&
         aggregate !== "count" &&
         aggregate !== "distinct") ||
      storedTypeServesAs(storedColumn.type, "number") !== false
   ) {
      return undefined;
   }
   return `the stored \`${measureName}\` (${storedColumn.type}) cannot be read as live's number`;
}

/**
 * A held rollup whose stored columns cannot read as live's
 * ({@link storedRollupReads}), as the persisted view's leg declines one.
 */
function storedReadSkip(refusal: string): LegDecline {
   return new LegDecline(
      "rollup_missing_field",
      `the stored rollup cannot answer with live's columns: ${refusal}`,
   );
}

/**
 * {@link checkCoverage}'s decline for `levels`, or undefined when it passes
 * or the levels could not be read (a missing table then refuses, failing
 * closed). The one coverage check, run on the caller's own compile when the
 * rollup has no table to compile its variant over, as on the variant's
 * compile when it has: it reads only the query's levels and the plan.
 */
function coverageDeclineOf(
   plan: RollupVariantPlan,
   levels: QueryLevelFacts | undefined,
   declared: readonly DerivedMeasure[],
): LegDecline | undefined {
   if (!levels) return undefined;
   try {
      checkCoverage(plan, levels, declared);
   } catch (error) {
      if (error instanceof LegDecline) return error;
      throw error;
   }
   return undefined;
}

/** The first level of `levels` (or a nest in it) that is not a `reduce`, by its stage word. */
function nonReduceLevel(levels: QueryLevelFacts): string | undefined {
   if (levels.kind !== "reduce") {
      return levels.kind === "project"
         ? "select:"
         : levels.kind === "index"
           ? "index:"
           : levels.kind;
   }
   for (const f of levels.fields) {
      if (!f.isNest) continue;
      if (!f.nest) return "nest";
      const inner = nonReduceLevel(f.nest);
      if (inner !== undefined) return inner;
   }
   return undefined;
}

/**
 * What a query on the base may group and filter by: the grain, each path a
 * stored column holds (`account.region`), and an extension's dimensions over
 * the grain.
 */
function queryGrainOf(
   plan: RollupVariantPlan,
   dimensions: readonly { name: string }[],
): Set<string> {
   return new Set([
      ...plan.grainDimensions,
      ...pathGrainEntries(plan).keys(),
      ...dimensions.map((d) => d.name),
   ]);
}

/**
 * Throw `MISSING_FIELD` when the compiled query returns, as a column, a
 * joined dimension a stored path column holds and the author annotated,
 * without the notes live's column carries (the served copy's rule for an
 * `inline=` record, model/ir/joined_field_output.ts). The variant's
 * record fields are given those notes before any query compiles
 * (`carryJoinedFieldAnnotations`), so a query's own `group_by:` returns
 * them; a view the variant compiled before that does not, and is answered
 * live. A view read by name resolves through the variant's run target, to
 * the variant's compile of it. A field that reads the path under another
 * name, a filter and a grouping by a dimension over it carry no notes live
 * either, and are served.
 */
function annotatedPathDecline(
   plan: RollupVariantPlan,
   routed: Awaited<ReturnType<typeof readPreparedQuery>>,
   variantModelDef: ModelDef | undefined,
): void {
   const annotated = new Map<string, Set<string>>();
   for (const p of plan.pathColumns ?? []) {
      if (!p.annotated) continue;
      const fields = annotated.get(p.join) ?? new Set<string>();
      fields.add(p.field);
      annotated.set(p.join, fields);
   }
   if (annotated.size === 0) return;
   const { pipeline } = routed;
   const struct = resolveStructRefSource<object>(
      routed.structRef,
      routed.modelDef ?? variantModelDef,
   );
   if (!struct) {
      throw new LegDecline(
         "rollup_missing_field",
         "the query's output columns cannot be read",
      );
   }
   const out = annotatedJoinedOutput(
      pipeline,
      (struct as { fields?: unknown }).fields,
      annotated,
   );
   if (out.output || out.unreadable) {
      throw new LegDecline(
         "rollup_missing_field",
         out.output
            ? `the query returns \`${out.output.path.join(".")}\` without the annotations live's column carries, as a view the rollup compiled before its record of stored columns was given them does; \`group_by: ${out.output.path.join(".")}\` written in the query, or in a nest, is served from the rollup with them`
            : "the query's output columns cannot be read",
      );
   }
}

/**
 * Throw a {@link LegDecline} unless every aggregate the compiled query computes
 * is a stored measure's merge and every fan-out grain dimension is fixed.
 * Read from the compiled query's IR (`queryLevelFacts`), never its text: the
 * variant source holds only the grain dimensions and the merged measures (the
 * partials are internal), so an aggregate the query computes itself counts the
 * rollup's rows, and any other read of a stored measure is its merge.
 *
 * Two kinds of grain dimension must be grouped or fixed at every level that
 * aggregates: the plan's own fan-out dimensions (read through a
 * join_many), and those a measure read at that level fans out across (a
 * join-level sum or count re-summed across groups that share its key).
 * A level that reads a measure other than by its bare name (an expression, a
 * filtered measure, a `calculate:`, a `having:`) is held to every measure's.
 */
function checkCoverage(
   plan: RollupVariantPlan,
   levels: QueryLevelFacts | undefined,
   /** The derived measures the variant declares ({@link derivedMeasures}). */
   derived: readonly DerivedMeasure[] = [],
): void {
   if (!levels) {
      throw new LegDecline(
         "rollup_count_semantics",
         "the query has no stage the rollup can answer",
      );
   }
   const fanOut = new Set(plan.fanOutDimensions);
   const measureFanOut = new Map(
      plan.rollupMeasures.map((m) => [m.name, m.fanOutDimensions]),
   );
   const anyMeasureFanOut = new Set(
      plan.rollupMeasures.flatMap((m) => m.fanOutDimensions),
   );
   // A derived measure named as is aggregates the stored measures it reads,
   // so it is held to their fan-out dimensions, as the same expression
   // written in the query is held to every measure's.
   for (const m of derived) {
      measureFanOut.set(m.name, [
         ...new Set(m.stored.flatMap((n) => measureFanOut.get(n) ?? [])),
      ]);
   }
   // A field named by a path a stored column holds (`account.region`) is
   // its grain entry. Only grouping by a path fixes it: a `where:` on one
   // does not (a single value would be exact, an `IN` or a range is not).
   const paths = pathGrainEntries(plan);
   const grainOfRef = (ref: readonly string[] | undefined) =>
      ref?.length === 1
         ? ref[0]
         : ref?.length === 2
           ? paths.get(ref.join("."))
           : undefined;
   const visit = (level: QueryLevelFacts, fixedAbove: ReadonlySet<string>) => {
      if (level.kind !== "reduce") {
         throw new LegDecline(
            "rollup_count_semantics",
            `a ${level.kind === "project" ? "select:" : level.kind === "index" ? "index:" : `${level.kind}`} stage reads the source's rows, which the rollup does not keep`,
         );
      }
      if (level.havings.some((h) => h.computesAggregate)) {
         throw new LegDecline(
            "rollup_count_semantics",
            "a having: filter aggregates the rollup's rows, not a stored measure",
         );
      }
      // The grain dimensions this level must group or fix.
      const required = new Set<string>();
      let aggregates = false;
      if (level.havings.length > 0) {
         aggregates = true;
         for (const d of anyMeasureFanOut) required.add(d);
      }
      const grouped = new Set<string>();
      for (const f of level.fields) {
         if (f.isNest) continue;
         if (f.computesAggregate) {
            throw new LegDecline(
               "rollup_count_semantics",
               `\`${f.name}\` aggregates the rollup's rows, not a stored measure`,
            );
         }
         if (f.ungrouped && (fanOut.size > 0 || anyMeasureFanOut.size > 0)) {
            throw new LegDecline(
               "rollup_grain_too_coarse",
               `\`${f.name}\` re-sums across a fan-out dimension of the rollup's grain`,
            );
         }
         const ref = grainOfRef(f.ref);
         const named = ref !== undefined ? measureFanOut.get(ref) : undefined;
         if (ref !== undefined && named === undefined) grouped.add(ref);
         else if (named !== undefined) {
            aggregates = true;
            for (const d of named) required.add(d);
         } else if (
            f.expressionType !== "scalar" &&
            f.expressionType !== "scalar_analytic"
         ) {
            // Any field the query defines that may read a measure: an
            // aggregate expression, an ungrouped one, or a `calculate:` over
            // a measure (`lag(total)`, `aggregate_analytic`), which computes
            // that measure at this level even when no `aggregate:` names it.
            // An unrecorded type fails closed the same way.
            aggregates = true;
            for (const d of anyMeasureFanOut) required.add(d);
         }
      }
      const fixed = new Set(fixedAbove);
      for (const d of [...fanOut, ...anyMeasureFanOut]) {
         if (grouped.has(d) || level.fixedByWhere.has(d)) fixed.add(d);
      }
      if (aggregates) {
         for (const d of fanOut) required.add(d);
         const loose = [...required].find((d) => !fixed.has(d));
         if (loose !== undefined) {
            throw new LegDecline(
               "rollup_grain_too_coarse",
               fanOut.has(loose)
                  ? `the query does not group by or fix \`${loose}\`, a fan-out dimension of the rollup's grain, so its measures would be counted once per value`
                  : `the query does not group by or fix \`${loose}\`, so a measure taken through a join would count each joined row once per value of it`,
            );
         }
      }
      for (const f of level.fields) {
         if (!f.isNest) continue;
         if (!f.nest) {
            throw new LegDecline(
               "rollup_count_semantics",
               `the nest \`${f.name}\` could not be read`,
            );
         }
         visit(f.nest, fixed);
      }
   };
   visit(levels, new Set());
}

/** The joined source's compiled declaration, as the join branch reads it. */
interface JoinedSourceDef {
   queryTimezone?: unknown;
   fields?: {
      name?: unknown;
      as?: unknown;
      e?: unknown;
      join?: unknown;
   }[];
}

/**
 * The join-branch choice: a branch is tried only for a query that reads
 * through its join (an unreadable one might), and only when the join offers
 * a rollup it can use. A {@link JoinNotRead} when the query reads nothing
 * through the join, the branch's refusal as a {@link LegDecline}, or
 * undefined to try it.
 */
export function joinBranchDecline(
   name: string,
   usage: readonly (readonly string[])[] | undefined,
   refusal: ReturnType<typeof joinRollupBranches>[number]["refusal"],
): Error | undefined {
   if (usage && !usage.some((p) => p[0] === name)) {
      return new JoinNotRead(name);
   }
   if (refusal) {
      return new LegDecline(refusal.code, refusal.callerDetail, {
         shapeCheck: true,
      });
   }
   return undefined;
}

/** The fields of `paths` read through the join `name`, by their names in it. */
function readThroughJoin(name: string, paths: readonly string[]): string[] {
   return paths
      .filter((p) => p.startsWith(`${name}.`))
      .map((p) => p.slice(name.length + 1));
}

/**
 * The grain check of a join branch: a field the query groups or filters by
 * through the join `name` must be one of the rollup's grain dimensions or
 * stored measures, else the rollup is too coarse.
 */
export function joinGrainDecline(
   name: string,
   shape: Pick<ReturnType<typeof queryShapeOf>, "groupedBy" | "filteredBy">,
   grain: ReadonlySet<string>,
   measures: ReadonlySet<string>,
): LegDecline | undefined {
   const coarse = readThroughJoin(name, [
      ...shape.groupedBy,
      ...shape.filteredBy,
   ]).find((f) => !grain.has(f) && !measures.has(f));
   if (coarse !== undefined) {
      return new LegDecline(
         "rollup_grain_too_coarse",
         `the query reads \`${name}.${coarse}\`, which the rollup's grain does not keep`,
         { shapeCheck: true },
      );
   }
   return undefined;
}

/**
 * The coverage check of a join branch: a measure the query aggregates through
 * the join `name` must be one the rollup stores (or a grain dimension).
 */
export function joinCoverageDecline(
   name: string,
   shape: Pick<ReturnType<typeof queryShapeOf>, "measures">,
   grain: ReadonlySet<string>,
   measures: ReadonlySet<string>,
): LegDecline | undefined {
   const missing = readThroughJoin(name, shape.measures).find(
      (m) => !measures.has(m) && !grain.has(m),
   );
   if (missing !== undefined) {
      return new LegDecline(
         "rollup_missing_field",
         `the query aggregates \`${name}.${missing}\`, which the rollup does not store`,
         { shapeCheck: true },
      );
   }
   return undefined;
}

/**
 * The grain check of a base branch, cheap, from the caller's own compile: what
 * the query groups and filters by must be in the grain (or a stored
 * measure), else the rollup is too coarse.
 */
export function grainDecline(
   shape: Pick<ReturnType<typeof queryShapeOf>, "groupedBy" | "filteredBy">,
   grain: ReadonlySet<string>,
   measures: ReadonlySet<string>,
): LegDecline | undefined {
   const coarse = [...shape.groupedBy, ...shape.filteredBy].find(
      (f) => !grain.has(f) && !measures.has(f),
   );
   if (coarse !== undefined) {
      return new LegDecline(
         "rollup_grain_too_coarse",
         `the query reads \`${coarse}\`, which the rollup's grain does not keep`,
         { shapeCheck: true },
      );
   }
   return undefined;
}

/**
 * The cheap checks of a base branch, from the caller's own compile, in
 * order: the grain ({@link grainDecline}), the stored measures
 * ({@link coverageDecline}), and the join_ones the grain reads
 * ({@link joinOneDecline}).
 */
function baseShapeDecline(
   plan: RollupVariantPlan,
   shape: Pick<
      ReturnType<typeof queryShapeOf>,
      "groupedBy" | "filteredBy" | "measures"
   >,
   grain: ReadonlySet<string>,
   measures: ReadonlySet<string>,
   keyVerdict: (join: string) => KeyVerdict,
): LegDecline | undefined {
   return (
      grainDecline(shape, grain, measures) ??
      coverageDecline(shape, measures) ??
      joinOneDecline(plan, shape, keyVerdict)
   );
}

/**
 * `COUNT_SEMANTICS` when the rollup's grain reads through a join_one
 * (`RollupVariantPlan.joinOneGrain`) that the query does not read, and the
 * build did not find the join's key unique (`keyVerdict`, the grain join key
 * check). The build joined it, so a key the data repeats repeated the rows
 * each partial summed; live joins it only for a query that reads one of its
 * fields, so a query that reads none (`group_by: period_month` over a grain
 * of `account.region` and `period_month`) would re-aggregate inflated
 * partials. The query reads the join when it groups, filters or aggregates
 * a field through it (`account.region`), a grain entry that reads it
 * (`region is account.region`), or a stored measure that does; it then joins
 * live as the build did, and the rows agree whatever the key holds. A key
 * the build's check found unique is read as repeating no row; the check is
 * a separate query after the build, so it reads the joined source as it was
 * then. A join the build joins past for the grain (`uncovered`) is never
 * read as unique.
 */
function joinOneDecline(
   plan: Pick<RollupVariantPlan, "joinOneGrain" | "rollupMeasures">,
   shape: Pick<
      ReturnType<typeof queryShapeOf>,
      "groupedBy" | "filteredBy" | "measures"
   >,
   keyVerdict: (join: string) => KeyVerdict,
): LegDecline | undefined {
   const reads = [...shape.groupedBy, ...shape.filteredBy, ...shape.measures];
   const measureReads = (name: string, join: string) =>
      plan.rollupMeasures.some(
         (m) =>
            m.name === name &&
            m.partials.some(
               (p) =>
                  p.leaf.joinPath[0] === join ||
                  p.leaf.reads.some((r) => r[0] === join),
            ),
      );
   let verdict = "unique" as KeyVerdict;
   let past = false;
   const unread = (plan.joinOneGrain ?? []).find(
      ({ join, grain, uncovered }) => {
         if (
            reads.some(
               (p) =>
                  p.startsWith(`${join}.`) ||
                  grain.includes(p) ||
                  measureReads(p, join),
            )
         ) {
            return false;
         }
         // Joined past it for the grain: no check of this key covers the rows
         // the other joins repeat, whatever one records.
         past = uncovered === true;
         verdict = past ? "unknown" : keyVerdict(join);
         return !requireUnique(verdict);
      },
   );
   if (unread === undefined) return undefined;
   const why = past
      ? "the build joined past it, through another join no key check covers, so a repeat there would have inflated the partials it summed"
      : verdict === "repeated"
        ? "the rollup's last build found its key held more than once in the joined source, so the partials it summed are inflated"
        : "its key was not checked unique when the rollup was built, so a repeat would have inflated the partials it summed";
   return new LegDecline(
      "rollup_count_semantics",
      // malloy-text: a decline detail for a person, not Malloy
      `the query reads nothing through \`${unread.join}\`, a join_one the rollup's grain reads (${unread.grain.map((g) => `\`${g}\``).join(", ")}): ${why}, where live, not joining it, counts each row once`,
      { shapeCheck: true },
   );
}

/**
 * The coverage check of a base branch: every measure the query aggregates must
 * be one the rollup stores.
 */
export function coverageDecline(
   shape: Pick<ReturnType<typeof queryShapeOf>, "measures">,
   measures: ReadonlySet<string>,
): LegDecline | undefined {
   const missing = shape.measures.find((m) => !measures.has(m));
   if (missing !== undefined) {
      return new LegDecline(
         "rollup_missing_field",
         `the query aggregates \`${missing}\`, which the rollup does not store`,
         { shapeCheck: true },
      );
   }
   return undefined;
}

/** What a query on one source could read a rollup through. */
interface RollupCandidates {
   readonly target?: {
      plans: RollupVariantPlan[];
      extension?: RollupQuery["extension"];
   };
   readonly branches: ReturnType<typeof joinRollupBranches>;
}

/** {@link RollupCandidates} for one query. */
interface AskedCandidates extends RollupCandidates {
   /** The source that declares the rollups, where the query names it by another name. */
   readonly asked?: string;
   /** Why no rollup of `target` answers it. */
   readonly decline?: LegDecline;
}

const NONE: AskedCandidates = { branches: [] };

/**
 * What a query on one candidate source declines by, or carries, before its
 * own shape is read: the same for every query on the source, so recorded
 * with the plans and looked up per query.
 */
interface RollupStatics {
   /** The live entry point's gates ({@link liveEntryPointGates}). */
   readonly gates?: EnforcedGates;
   /** Whether the source sets its own `timezone:`. */
   readonly timeZoned: boolean;
   /**
    * For a source that extends or renames the rolled-up one, what it adds
    * ({@link checkExtension}), or why its base's rollups decline.
    */
   readonly extension?: { delta: SourceDelta } | { decline: LegDecline };
   /**
    * Each join branch's decline past the entry point's gates
    * ({@link joinGateDecline}), by the branch's index; empty when ungated.
    */
   readonly branchGates: readonly (LegDecline | undefined)[];
}

/** {@link RollupStatics} of the source `def`, as `modelDef` declares it. */
function rollupStaticsOf(
   def: object,
   modelDef: unknown,
   candidates: RollupCandidates,
): RollupStatics {
   const gates = liveEntryPointGates(def, modelDef);
   let extension: RollupStatics["extension"];
   const baseDef = candidates.target?.extension?.baseDef;
   if (baseDef !== undefined) {
      try {
         extension = { delta: checkExtension(def, baseDef) };
      } catch (error) {
         if (!isDeclineOf(error, "rollup")) throw error;
         extension = { decline: error };
      }
   }
   return {
      ...(gates ? { gates } : {}),
      timeZoned: timezoneOf(def) !== undefined,
      ...(extension ? { extension } : {}),
      branchGates: gates
         ? candidates.branches.map(({ branch }) =>
              joinGateDecline(gates, def, branch.plan),
           )
         : [],
   };
}
