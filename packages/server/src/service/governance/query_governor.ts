// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `QueryGovernor`: the authorization half of a {@link Model}. It owns every gate a query passes through after the
 * query boundary admits it — locks, caller joins, the row-level graft and its
 * proof, the bind guards and the `#(carries)` ceiling — and is the only code
 * that mints a {@link CallerRunnable}.
 *
 * It reads the model it governs through {@link GovernorHost}, never by
 * importing `../package/model.ts` (lint rule R3); gate classification goes through
 * {@link GateClassificationDeps}.
 */

import {
   surfaceOf,
   currentSurfaceRule,
   type SurfaceRule,
   withHiddenSourcesBack,
   fullModelIndex,
   type FullModelIndex,
} from "./surface_view";
import type { QueryBoundaryPolicy } from "../model/model_policy";
import {
   GivenValue,
   isSourceDef,
   ModelDef,
   ModelMaterializer,
   QueryMaterializer,
   type FilterCondition,
   type SourceDef,
} from "@malloydata/malloy";
import { components } from "../../api";
import {
   AccessDeniedError,
   BadRequestError,
   NotQueryableError,
   OffSurfaceError,
} from "../../errors";
import { logger } from "../../logger";
import {
   enforcedGatesOf,
   summarizeQueryAccess,
   type EnforcedGates,
   type QueryAudit,
} from "./access_record";
import { ceilingRefusal, modelDeclaresCarries } from "./classification";
import {
   annotationTexts,
   ownLevelNotes,
   type AnnotationNote,
} from "../core/annotations/annotations";
import {
   containsAuthorizeAnnotationTag,
   type RowLevelGateRejectionCause,
} from "./authorize";
import { gateGivens } from "./gate";
import { ACCESS_FILTER_ROUTE, AUTHORIZE_ROUTE } from "./authorize_routes";
import { OracleGuard } from "./oracle_guard";
import { parseFilterAnnotation, type FilterDefinition } from "./filter";
import {
   buildDerivationBaseMap,
   buildJoinBaseMap,
   buildSourceAliasMap,
   collectIdentifierNames,
   extractRunTargets,
   extractRunTargetSourceName,
   extractRunTargetSourceNames,
   namesOnlyAsPathHeads,
   stripMalloyCommentsAndLiterals,
} from "../core/query_text";
import {
   CallerJoinWalkError,
   collectCallerJoins,
   declaredSourceJoinAliases,
   derivationTerminals,
   locateCallerJoin,
   resolveCallerJoin,
   type CallerJoin,
   type CallerJoinPath,
   type CallerJoinResolution,
   type CallerRegion,
   type CallerSource,
   type PreparedQueryIr,
} from "./caller_joins";
import {
   type IrQueryLike,
   preparedQueryView,
   readPreparedQuery,
   resolveStructRef,
   runTargetSourceOf,
   sqlTargetRef,
   queryGivenUsageIds,
} from "../model/ir/prepared_query";
import {
   callerMaterializer,
   mintBuildRunnable,
   mintCallerRunnable,
   mintCheckedRunnable,
   type BuildRunnable,
   type CallerRunnable,
   type CheckedRunnable,
} from "./governed_runnable";
import {
   resolveCompositeResolvedBase,
   resolveQuerySourceBase,
} from "../model/ir/source_graph";
import { givenWhereCodes } from "../model/ir/compiled_model";
import {
   arrayQueryJoinRefusal,
   arrayQueryJoins,
   governsAccess,
} from "../model/ir/array_query";
import {
   assertFilterDimensionBindsToDeclaringSource,
   assertGraftedGateBindsToDeclaringSource,
   graftedGateRebindByModel,
   assertInheritedSourceFiltersBind,
   findFilterAnnotationDeclaringSource,
   InheritedFilterUnverifiedError,
   inheritedFilterReasonOf,
   type DocumentLocationLike,
   type SiblingModelDefResolver,
   type StageLike,
} from "./filter_binding_guard";
// Aliased with an `Impl` suffix because `QueryGovernor` declares private wrapper
// methods of the same names; without the alias, converting one of them to an
// arrow-function property would recurse instead of delegating.
import {
   collectEntryPointGates as collectEntryPointGatesImpl,
   createGateClassificationDeps,
   resolveGateShape as resolveGateShapeImpl,
   derivationLevel,
   resolveGraftTarget as resolveGraftTargetImpl,
   type DerivationLanding,
   type GateClassificationDeps,
   type GateEntry,
   type GraftScope,
   type RowLevelGraftEntry,
} from "./gate_classification";
import {
   recordAuthorizeBypass,
   recordLockDecision,
   recordRowLevelGateDecision,
   recordRowLevelGateRejected,
   recordInheritedFilterUnverified,
   type AuthorizeBypassEntryPoint,
   type AuthorizeGateSite,
} from "./authorize_metrics";
import { decideLock, type LockOutcome } from "./authorize_lock";
import { type HydrationRuntime } from "../model/model_runtime";
import { errMessage } from "../../utils";

/** One caller join the live query reaches, and what it resolves to. */
type ResolvedCallerJoin = {
   callerJoin: CallerJoin;
   compiledModelDef: ModelDef;
   resolution: CallerJoinResolution;
};

/**
 * The shared tail of every gate resolution that is not a row filter: a
 * `#(authorize)` lock is DECIDED, and anything else — or a lock that does not
 * admit this caller — is a 403 naming only the source.
 *
 * Shared by `assertAuthorized`'s pre-compile gate and `probeEntryPointGates`
 * so both reach the same answer; a divergence between them would be a schema
 * oracle.
 */
function denyUnlessAdmitted(
   resolution:
      | {
           shape: "lock";
           condition: { e?: unknown };
           givenNamesById: ReadonlyMap<string, string>;
        }
      | { shape: "rejected"; cause?: RowLevelGateRejectionCause },
   givens: Record<string, GivenValue>,
   label: string,
   site: AuthorizeGateSite = "entry_point",
): void {
   if (resolution.shape === "lock") {
      const outcome = decideLock(
         resolution.condition.e,
         (id) => resolution.givenNamesById.get(id),
         givens,
      );
      if (outcome === "admit") {
         recordLockDecision("admitted", site);
         return;
      }
      // Both refusals are the same 403 to the caller; only the label differs,
      // so an operator can alert on a gate that could not be decided without
      // firing on one that is working.
      recordLockDecision(
         outcome === "unresolvable" ? "denied_unresolvable" : "denied_by_lock",
         site,
      );
      if (outcome === "unresolvable") {
         // The caller's 403 is the same `ACCESS_DENIED` either way; the log
         // and the metric are where a gate that could not be decided shows.
         logger.info("A lock could not be decided; denying", {
            source: label,
            site,
         });
      }
      throw AccessDeniedError.forSource(label, "lock");
   }
   recordLockDecision("denied_unresolvable", site);
   // Also booked on the row-level counter: a gate refused at shape resolution
   // is a fail-closed rejection, and `denied_by_gate` must count all of them.
   // `cause` is a finer label, not a substitute.
   recordRowLevelGateDecision("denied_by_gate", site);
   if (resolution.cause) recordRowLevelGateRejected(resolution.cause);
   logger.info("A gate could not be resolved; denying", {
      source: label,
      site,
      ...(resolution.cause ? { cause: resolution.cause } : {}),
   });
   // Booked as a row filter's refusal, as the row-level metric books it.
   throw AccessDeniedError.forSource(label, "row_filter");
}

/**
 * Whether two {@link EnforcedGates} hold the same gates: per route, the same
 * set of expressions. A gate reached twice (own and inherited, or by two
 * checks) counts once; order does not matter. Givens are read by name from
 * the expression text and bound from the one request, so equal text is the
 * same gate with the same givens.
 */
export function sameGateSet(a: EnforcedGates, b: EnforcedGates): boolean {
   const same = (x: readonly string[], y: readonly string[]) => {
      const xs = new Set(x);
      const ys = new Set(y);
      return xs.size === ys.size && [...xs].every((e) => ys.has(e));
   };
   return (
      same(a.authorize, b.authorize) && same(a.accessFilter, b.accessFilter)
   );
}

/**
 * Budget for a walk over a request's own derivation declarations. Exceeding it
 * fails the proof (and so denies), so it only has to exceed any real chain.
 *
 * {@link QueryGovernor.requestChainProvesUngated} counts total names visited, while
 * {@link Model.derivesFromCurated} counts stack depth (its every-base proof
 * recurses). Both deny on exhaustion, so the divergence can only over-deny.
 * Bounding depth leaves O(edges x depth) work, which is not a DoS lever:
 * `every` short-circuits on the first failing base and positives are memoized.
 */
export const REQUEST_CHAIN_MAX_NAMES = 64;

/** The one sentence a gated model answers a hidden, hidden-and-locked or absent name with. */
const GENERIC_NOT_QUERYABLE = "Query target is not queryable.";

/** A run target's given-reading terms, its own and each join's, by text. */
interface GivenTerms {
   own: string[];
   joins: ReadonlyMap<string, string[]>;
}

/**
 * Whether a routed compile applies the live one's given-reading terms: its
 * run target's exactly, and each join it declares exactly as live's join of
 * that name (a join live does not have differs).
 */
function sameGivenTerms(live: GivenTerms, routed: GivenTerms): boolean {
   const same = (a: readonly string[], b: readonly string[] | undefined) =>
      b !== undefined && a.join("\u0000") === b.join("\u0000");
   if (!same(live.own, routed.own)) return false;
   for (const [name, codes] of routed.joins) {
      if (!same(codes, live.joins.get(name))) return false;
   }
   return true;
}

/**
 * One request to {@link QueryGovernor.govern}: who is asking (givens and
 * privileges), and what the caller wrote.
 */
export interface GovernRequest {
   /** The caller's givens as supplied; gates read `givens ?? {}`. */
   givens: Record<string, GivenValue> | undefined;
   /** Skip the gate walk (never settable from ingress); the bypass is audited. */
   bypassAuthorize?: boolean;
   /**
    * The compiled half of the query boundary, for an admission the early
    * check DEFERRED (see `Model.assertQueryBoundaryEarly`). Absent when the
    * boundary is already settled: cleared early, or lifted by privilege.
    */
   boundary?: { compiledSource: string | undefined; query?: string };
   /**
    * Where caller-written text sits. Its joins are found in
    * {@link CompiledQuery.live} and gated like extra run targets.
    */
   callerRegion?: CallerRegion;
   /** The caller's own query text; arms the laundered-entry-point check. */
   callerQueryText?: string;
   /** See `authorizeAndBindRunnable`'s options. */
   recompile?: (
      materializer: ModelMaterializer,
      grafts: ReadonlyArray<{
         graftTarget: string;
         landing?: DerivationLanding;
         condition: FilterCondition;
      }>,
   ) => QueryMaterializer;
   /** See `authorizeAndBindRunnable`'s options. */
   graftScope?: GraftScope;
   /**
    * The router let `compiled.runnable`, a variant that keeps the author's
    * text (the served copy, R3), past a gate on the query's entry point. The
    * veto read the gate off the LIVE compile; this re-proves it on the routed
    * one: the request must carry that variant's own `graftScope` and the
    * `live` compile, and governing must enforce there exactly the gates the
    * live entry point carries (see `sameGateSet`), or the query is denied.
    */
   routedPastEntryPointGate?: boolean;
   /**
    * The routed compile writes again the run target's given-reading `where:`
    * terms its stored table left out (a `#(rollup)` rollup's variant).
    * Re-proven on that compile: its run target must apply exactly the
    * given-reading terms the live run target does, by text, or the query is
    * denied, so a variant that lost one never answers with every caller's
    * rows.
    */
   reprovesGivenTerms?: boolean;
   /** See `authorizeAndBindRunnable`'s options. */
   bypassAlreadyNoted?: boolean;
   /**
    * The caller will never execute what comes back (`/compile`); see
    * `authorizeAndBindRunnable`'s options.
    */
   checkOnly?: boolean;
   /** See `authorizeAndBindRunnable`'s options. */
   skipOwnSourceGate?: boolean;
   /** See `authorizeAndBindRunnable`'s options. */
   compileCallerText?: string;
   /**
    * The `#(carries)` ceiling: checked unless absent or bypassed. `source`
    * names the entry for a refusal's access record, read off the governed
    * runnable when it needs one.
    */
   ceiling?: {
      audit: QueryAudit;
      source: (
         governed: CallerRunnable,
      ) => string | undefined | Promise<string | undefined>;
      /**
       * `"served_copy"` when the router answered from the served copy (the
       * author's text re-rooted on stored tables), so the ceiling is read on
       * {@link CompiledQuery.runnable}, the compile that answers. The live
       * compile is still checked whenever it compiles. Any other
       * routed shape carries no annotations to read a ceiling from, so it
       * stays on the live compile.
       */
      answeredBy?: "served_copy";
   };
}

/** The compiled query {@link QueryGovernor.govern} decides. */
export interface CompiledQuery {
   /** The runnable to govern; what comes back is it, or its grafted recompile. */
   runnable: QueryMaterializer;
   /**
    * The LIVE compile of the caller's text, where caller joins are found and
    * the ceiling reads. Defaults to the governed runnable.
    */
   live?: QueryMaterializer;
}

/** What {@link QueryGovernor.govern} decided, for the access record. */
export interface GovernDecision {
   /**
    * The gates enforcement evaluated (on the bypass: found in force and
    * skipped); undefined when the bypass could not read the run target.
    */
   enforced: EnforcedGates | undefined;
   /** The row-level grafts attached to the governed runnable; empty if none. */
   grafts: readonly RowLevelGraftEntry[];
}

type ApiSource = components["schemas"]["Source"];
type ApiGiven = components["schemas"]["Given"];
type ApiQuery = components["schemas"]["Query"];

/**
 * What a {@link QueryGovernor} reads from the model it governs: the compiled
 * state (read live, since a notebook's cells are attached after construction)
 * and the query boundary's own answers, which stay with the model because
 * discovery curation shares them.
 */
export interface GovernorHost {
   readonly packageName: string;
   readonly modelPath: string;
   /** See `ModelState.gateRuntime`: absent, every row-level gate denies. */
   readonly gateRuntime: HydrationRuntime | undefined;
   /**
    * Whether a compiled entry point is a table the package's extracts bind
    * (`<connection>:<path>` of a declared target): the copy is built for no
    * caller (a gated extract query is refused at load), so reading it is
    * model-declared, not a request laundering a gated source.
    */
   isExtractTable?(entryPoint: string): boolean;
   modelDef(): ModelDef | undefined;
   modelMaterializer(): ModelMaterializer | undefined;
   sources(): ApiSource[] | undefined;
   queries(): ApiQuery[] | undefined;
   givens(): ApiGiven[] | undefined;
   filterMap(): Map<string, FilterDefinition[]>;
   siblingModelDefResolver(): SiblingModelDefResolver | undefined;
   queryBoundary(): QueryBoundaryPolicy;
   isCuratedSource(name: string): boolean;
   isCuratedQuery(name: string): boolean;
   derivesFromCurated(
      name: string,
      query?: string,
      derivationContext?: string,
   ): boolean;
   notQueryable(
      refusal: string,
      explainable: boolean,
      refused: "model" | "source" | "query",
      name?: string,
   ): NotQueryableError;
   assertQueryBoundaryEarly(
      sourceName?: string,
      queryName?: string,
      query?: string,
      derivationContext?: string,
   ): "cleared" | "deferred";
   assertQueryBoundaryCompiled(
      compiledSource: string | undefined,
      query?: string,
      derivationContext?: string,
   ): void;
   ensureSharedQueryModel(
      materializer: ModelMaterializer | undefined,
   ): Promise<void>;
}

/** The info line an unverified inherited filter is logged under, by kind. */
const INHERITED_FILTER_DENY_LINE = {
   where: "Inherited where: could not be verified; denying",
   access_filter: "Inherited access filter could not be verified; denying",
} as const;

/**
 * A grafted gate whose condition the model's own text rebinds: the guard's
 * refusal, and the label of the graft it failed on, which the denial names.
 */
class ReboundGraft extends Error {
   constructor(
      readonly refusal: InheritedFilterUnverifiedError,
      readonly label: string,
   ) {
      super(refusal.message);
      this.name = "ReboundGraft";
   }
}

/**
 * A grafted gate that reads its own field on the rows it filters, but was
 * checked on the output of `declared`, a source the request's text derives
 * from them with `->`, where that field is gone.
 */
class GateFieldDroppedByOutput extends Error {
   constructor(
      message: string,
      readonly declared: string,
   ) {
      super(message);
      this.name = "GateFieldDroppedByOutput";
   }
}

/** Whether the caller sent every given `rowLevel`'s gates read. */
function suppliedEveryGiven(
   rowLevel: readonly RowLevelGraftEntry[],
   givens: Record<string, GivenValue>,
): boolean {
   return rowLevel.every((g) =>
      g.givenNames.every((name) => Object.hasOwn(givens, name)),
   );
}

/**
 * The file an unverified filter's declaration is in, for the log: `/compile`
 * append scope compiles the saved model and the caller's text as one virtual
 * file (`__compile_check.malloy`), so a declaration there is the saved
 * model's when it starts before the caller's text, and the request's own
 * otherwise. Empty when it cannot be told.
 */
export function declaringFileOf(
   filter: { declaringFile?: string; declaringLine?: number } | undefined,
   region: CallerRegion | undefined,
): { declaringFile?: string } {
   const file = filter?.declaringFile;
   if (file === undefined) return {};
   if (region?.kind !== "span" || file !== region.url) {
      return { declaringFile: file };
   }
   const line = filter?.declaringLine;
   if (line === undefined) return {};
   if (line >= region.fromLine) return { declaringFile: "<request text>" };
   return region.savedUrl !== undefined
      ? { declaringFile: region.savedUrl }
      : {};
}

export class QueryGovernor {
   private get packageName(): string {
      return this.host.packageName;
   }
   private get modelPath(): string {
      return this.host.modelPath;
   }
   private get modelDef(): ModelDef | undefined {
      return this.host.modelDef();
   }
   /** The model last indexed for restoring hidden sources, and its index. */
   private hiddenIndex?: { of: ModelDef; index: FullModelIndex };
   /** The index of the model the request is governed by, rebuilt only when that model changes. */
   private hiddenSourcesIndex(): FullModelIndex | undefined {
      const full = this.modelDef;
      if (!full) return undefined;
      if (this.hiddenIndex?.of !== full)
         this.hiddenIndex = { of: full, index: fullModelIndex(full) };
      return this.hiddenIndex.index;
   }
   private get modelMaterializer(): ModelMaterializer | undefined {
      return this.host.modelMaterializer();
   }
   private get sources(): ApiSource[] | undefined {
      return this.host.sources();
   }
   private get queries(): ApiQuery[] | undefined {
      return this.host.queries();
   }
   private get givens(): ApiGiven[] | undefined {
      return this.host.givens();
   }
   private get filterMap(): Map<string, FilterDefinition[]> {
      return this.host.filterMap();
   }
   private get siblingModelDefResolver(): SiblingModelDefResolver | undefined {
      return this.host.siblingModelDefResolver();
   }
   private get queryBoundary(): QueryBoundaryPolicy {
      return this.host.queryBoundary();
   }
   private isCuratedSource(name: string): boolean {
      return this.host.isCuratedSource(name);
   }
   private isCuratedQuery(name: string): boolean {
      return this.host.isCuratedQuery(name);
   }
   private derivesFromCurated(
      name: string,
      query?: string,
      derivationContext?: string,
   ): boolean {
      return this.host.derivesFromCurated(name, query, derivationContext);
   }
   private notQueryable(
      refusal: string,
      explainable: boolean,
      refused: "model" | "source" | "query",
      name?: string,
   ): NotQueryableError {
      return this.host.notQueryable(refusal, explainable, refused, name);
   }
   private assertQueryBoundaryEarly(
      sourceName?: string,
      queryName?: string,
      query?: string,
      derivationContext?: string,
   ): "cleared" | "deferred" {
      return this.host.assertQueryBoundaryEarly(
         sourceName,
         queryName,
         query,
         derivationContext,
      );
   }
   private ensureSharedQueryModel(
      materializer: ModelMaterializer | undefined,
   ): Promise<void> {
      return this.host.ensureSharedQueryModel(materializer);
   }

   /**
    * Given names (`$NAME`) a gate reachable in this model reads, own or
    * inherited (the walk {@link assertAuthorizedForAllSources} runs), that are
    * on the model's given surface: the names a caller can send for a gate
    * here, which {@link unboundGateDenial} reads. Computed at construction.
    * A name off the surface (a gate an importer renamed the given of, or one
    * declared more than one import hop away) can never be bound here, so a
    * caller who leaves it out has not left out a gate's given.
    */
   public readonly authorizeReferencedGivenNames: Set<string> = new Set();
   /**
    * The gates' given names off the model's given surface, which
    * {@link filterGivensToModelSurface} drops rather than forwards.
    */
   private gateGivenNamesOffSurface: Set<string> = new Set();
   /** Entry-point gates per declared source name — see
    *  {@link computeEntryPointGatesBySource}. The one answer that
    *  `sources[].authorize`, {@link getAuthorize} and the early gate all read. */
   private allEntryPointGatesBySource: Map<string, GateEntry[]> = new Map();
   /**
    * {@link allEntryPointGatesBySource} as caller text sees the model: under a
    * request's surface rule (surface_view.ts), a source off the surface is
    * not in it, so a name the caller declares itself is never read as that
    * source. The model-wide questions (does any source carry a gate, which
    * givens do gates read) read the whole map.
    */
   private get entryPointGatesBySource(): ReadonlyMap<string, GateEntry[]> {
      const rule = currentSurfaceRule();
      if (!rule) return this.allEntryPointGatesBySource;
      let gates = this.surfaceGatesBySource.get(rule);
      if (!gates) {
         gates = new Map(
            [...this.allEntryPointGatesBySource].filter(
               ([name]) => !this.offSurface(name),
            ),
         );
         this.surfaceGatesBySource.set(rule, gates);
      }
      return gates;
   }
   private readonly surfaceGatesBySource = new WeakMap<
      SurfaceRule,
      ReadonlyMap<string, GateEntry[]>
   >();
   /** True when {@link entryPointGatesBySource} could not be built: it is
    *  then empty, and a reader that would read "no gate" from it answers as
    *  if every source were gated. */
   private entryPointGatesUnresolved = false;
   /**
    * The runtime that produced this model, retained ONLY so a row-level gate
    * can be enforced by grafting its condition onto a copied `ModelDef` (see
    * `buildGraftedMaterializer`). Passed at construction (`ModelState.gateRuntime`)
    * by `Model.create` and `fromSerialized`; without it `authorizeAndBindRunnable`
    * denies any row-level gate (fail closed).
    *
    * Held explicitly rather than read off `ModelMaterializer`'s `protected
    * runtime`: a Malloy rename of that field would silently turn every
    * row-level gate into a fleet-wide deny.
    */
   private readonly gateRuntime: HydrationRuntime | undefined;
   /**
    * This model's {@link GateClassificationDeps}, built once (lazily, so
    * `this.givens` is settled) and held for the instance's life: a reload
    * constructs a fresh `Model`, so the cache never outlives its model.
    *
    * `gateShapeCache` holds the lifted condition too, so grafting reuses the
    * one probe compile per `(cacheScope, graftTarget, filterText)`. It is
    * uncapped, unlike {@link graftedMaterializerCache}, because every key
    * component comes from the model's own shape, never from a request.
    */
   private gateClassificationDepsCache: GateClassificationDeps | undefined;
   /**
    * Grafted `ModelMaterializer`s, memoized per `cacheScope` + sorted set of
    * `(graftTarget, filterText)` pairs (see `getOrBuildGraftedMaterializer`).
    * A graft never depends on a caller's givens or query text (those bind at
    * `run()`), so requests hitting the same gate set share the expensive
    * `structuredClone`. `cacheScope` is in the key so a graft built against
    * one scope's modelDef, such as a served copy's or a rollup's, is never
    * served for another scope.
    */
   private graftedMaterializerCache: Map<string, ModelMaterializer> = new Map();
   /**
    * Entry cap for {@link graftedMaterializerCache}. Each entry retains a full
    * `structuredClone(modelDef)` (~1.35x the serialized ModelDef), so uncapped
    * a large gated notebook could pin hundreds of MiB. 32 covers a normal
    * package; a miss costs latency (one clone + reload), never correctness.
    */
   private static readonly GRAFTED_MATERIALIZER_CACHE_MAX = 32;
   /**
    * The gates enforcement evaluated for each runnable
    * {@link authorizeAndBindRunnable} returned (see `EnforcedGates`): what the
    * access record reports, so a record says what was decided rather than
    * what a load-time lookup by name finds.
    */
   private readonly enforcedGatesByRunnable = new WeakMap<
      QueryMaterializer,
      EnforcedGates
   >();

   /**
    * `QueryMaterializer`s that `authorizeAndBindRunnable` returned with a
    * row-level filter attached. Keyed by object identity because `Model` is
    * shared across concurrent requests and a per-instance flag would race.
    * Used to keep a filtered query off the storage-serve tier (which cannot
    * bind the filter's given) and to record `empty_after_filter`.
    */
   private readonly rowLevelFilteredRunnables = new WeakMap<
      QueryMaterializer,
      readonly RowLevelGraftEntry[]
   >();

   /**
    * The advisory pre-compile checks (see {@link OracleGuard}), sequenced
    * over this governor's own gates. Never the authority: {@link govern} is.
    */
   public readonly oracle: OracleGuard;

   constructor(private readonly host: GovernorHost) {
      this.gateRuntime = host.gateRuntime;
      this.oracle = new OracleGuard({
         assertAuthorized: (
            sourceName,
            givens,
            bypassAuthorize,
            graftScope,
            wholeModel,
         ) =>
            this.assertAuthorized(
               sourceName,
               givens,
               bypassAuthorize,
               graftScope,
               wholeModel,
            ),
         offSurface: (name) => this.offSurface(name),
         assertCallerJoinBasesEarly: (query, givens, decided) =>
            this.assertCallerJoinBasesEarly(query, givens, decided),
         assertLocksOnAppearingNames: (
            text,
            givens,
            bypassAuthorize,
            decided,
            admittedRunTarget,
         ) =>
            this.assertLocksOnAppearingNames(
               text,
               givens,
               bypassAuthorize,
               decided,
               admittedRunTarget,
            ),
         assertLocksOnRequestDeclaredBases: (
            entryPoint,
            query,
            givens,
            bypassAuthorize,
         ) =>
            this.assertLocksOnRequestDeclaredBases(
               entryPoint,
               query,
               givens,
               bypassAuthorize,
            ),
         sources: () => this.sources,
         queries: () => this.queries,
      });
      // `collectEntryPointGates` is the single definition of what gates a
      // source as an entry point: it follows the `inherits`/registry chain AND
      // a query-source's derivation base. The extractor's `sources[].authorize`
      // sees only `inherits`, so a derived source (`source: laundered is
      // locked_src -> {...}`) would read as ungated. Computed here because
      // both load paths (in-process and worker) reach the constructor.
      try {
         this.allEntryPointGatesBySource =
            this.computeEntryPointGatesBySource();
      } catch (error) {
         this.allEntryPointGatesBySource = new Map();
         this.entryPointGatesUnresolved = true;
         logger.error(
            "Could not read the entry-point gates; discovery hides every source of this model",
            { error },
         );
      }
      // Make introspection agree with enforcement: downstream enforcers read
      // `sources[].authorize`/`accessFilter`, and the narrower extraction-time
      // value would report a gated source as unrestricted. Mutated in place so
      // getSources()/getAuthorize()/the early gate share one answer; split by
      // route so the two wire fields cannot disagree.
      for (const source of this.sources ?? []) {
         if (!source.name) continue;
         const gates = this.allEntryPointGatesBySource.get(source.name);
         const exprsForRoute = (route: string): string[] | undefined => {
            const exprs = gates
               ?.filter((g) => g.route === route)
               .flatMap((g) => g.exprs);
            return exprs && exprs.length > 0 ? exprs : undefined;
         };
         const lockExprs = exprsForRoute(AUTHORIZE_ROUTE);
         if (lockExprs) source.authorize = lockExprs;
         const filterExprs = exprsForRoute(ACCESS_FILTER_ROUTE);
         if (filterExprs) source.accessFilter = filterExprs;
      }
      // A malformed gate reachable only through a join/derivation must not
      // throw out of the constructor.
      try {
         const surface = new Set((this.givens ?? []).map((g) => g.name));
         for (const name of this.computeAuthorizeReferencedGivenNames()) {
            (surface.has(name)
               ? this.authorizeReferencedGivenNames
               : this.gateGivenNamesOffSurface
            ).add(name);
         }
      } catch (error) {
         this.authorizeReferencedGivenNames.clear();
         this.gateGivenNamesOffSurface.clear();
         logger.warn(
            "Could not read the gates' given names; a missing gate given answers Malloy's error rather than the opaque 403",
            { modelPath: this.modelPath, error },
         );
      }
   }

   /**
    * Govern one compiled query, in a fixed sequence, and return the only
    * runnable that may execute plus what was decided:
    *
    *  1. boundary: the compiled query boundary (404) for a deferred
    *     admission, then the boundary for the caller's own joins;
    *  2. locks: every entry-point gate decided ({@link probeEntryPointGates}),
    *     and a request-declared entry point proven not laundered;
    *  3. caller joins: each caller-written join gated as an extra run target;
    *  4. graft + proof: row-level conditions grafted onto one copied model
    *     and proven landed;
    *  5. bind guards: every filter proven to read the field it was written
    *     against;
    *  6. ceiling: the `#(carries)` ceiling (not under the bypass).
    *
    * Steps 2-5 are {@link authorizeAndBindRunnable}, the one minter of a
    * {@link CallerRunnable}. Any step refuses by throwing. The pre-compile
    * checks ({@link OracleGuard}) are advisory and never replace a step here.
    */
   public async govern(
      request: Omit<GovernRequest, "checkOnly">,
      compiled: CompiledQuery,
   ): Promise<{ runnable: CallerRunnable; decision: GovernDecision }> {
      // Never check-only: a check admits a decidable row filter ungrafted,
      // and what comes back here is run. A check is {@link check}'s.
      return this.decide({ ...request, checkOnly: false }, compiled);
   }

   /**
    * {@link govern} for a caller that will NEVER run what comes back
    * (`/compile`): every gate decided, and a row filter whose givens the
    * caller supplied admitted without its graft, since nothing runs. Its
    * result is a {@link CheckedRunnable}, which only `compiledSQL` accepts.
    */
   public async check(
      request: Omit<GovernRequest, "checkOnly">,
      compiled: CompiledQuery,
   ): Promise<CheckedRunnable> {
      const { runnable } = await this.decide(
         { ...request, checkOnly: true },
         compiled,
      );
      return mintCheckedRunnable(callerMaterializer(runnable));
   }

   /** {@link govern} and {@link check}: the one decision, in a fixed sequence. */
   private async decide(
      request: GovernRequest,
      compiled: CompiledQuery,
   ): Promise<{ runnable: CallerRunnable; decision: GovernDecision }> {
      const { live } = compiled;
      if (request.boundary) {
         this.host.assertQueryBoundaryCompiled(
            request.boundary.compiledSource,
            request.boundary.query,
         );
         await this.assertHiddenBasesReadOnlyThroughAuthoredStages(
            live ?? compiled.runnable,
         );
         // The LIVE compile keeps the caller's joins; a routed one does not.
         if (request.callerRegion && live) {
            await this.assertCallerJoinsQueryable(live, request.callerRegion);
         }
      }
      if (
         request.routedPastEntryPointGate &&
         !request.bypassAuthorize &&
         !request.graftScope
      ) {
         // Grafting on the author's scope would recompile against the live
         // model and silently answer live under a routed answer record.
         await this.denyRoutedPastGate(compiled.runnable, "no_graft_scope");
      }
      if (
         request.routedPastEntryPointGate &&
         !request.bypassAuthorize &&
         (!live || (await this.liveHasDerivationBaseRowGate(live)))
      ) {
         // A row filter the live entry point inherits through `->` filters
         // the base's rows before the derivation runs. A routed variant keeps
         // gates on its own output only, so it cannot answer that: the plan
         // never builds such a source, and this refuses one that slipped by.
         await this.denyRoutedPastGate(
            compiled.runnable,
            "derivation_base_row_gate",
         );
      }
      const governed = await this.authorizeAndBindRunnable(
         compiled.runnable,
         request.givens ?? {},
         {
            recompile: request.recompile,
            bypassAuthorize: request.bypassAuthorize,
            graftScope: request.graftScope,
            routedVariant:
               request.routedPastEntryPointGate && !request.bypassAuthorize,
            skipOwnSourceGate: request.skipOwnSourceGate,
            compileCallerText: request.compileCallerText,
            callerQueryText: request.callerQueryText,
            checkOnly: request.checkOnly,
            callerJoins:
               request.callerRegion && live
                  ? { runnable: live, region: request.callerRegion }
                  : undefined,
            bypassAlreadyNoted: request.bypassAlreadyNoted,
         },
      );
      // The runnable just decided, read by the proofs below; only `governed`
      // leaves this method.
      const runnable = callerMaterializer(governed);
      if (request.routedPastEntryPointGate && !request.bypassAuthorize) {
         // The routed compile must enforce EXACTLY the gates the live entry
         // point does, by route and expression, own and inherited. One gate
         // found is not the gate set: a routed form that kept the lock but
         // lost the filter would answer rows live refuses. A live set that
         // cannot be read, or is empty, denies too.
         const expected = live
            ? await this.liveEntryPointGateSet(live)
            : undefined;
         const enforced = this.enforcedGatesByRunnable.get(runnable);
         if (!expected || !enforced) {
            await this.denyRoutedPastGate(compiled.runnable, "no_gate_found");
         } else if (!sameGateSet(expected, enforced)) {
            await this.denyRoutedPastGate(
               compiled.runnable,
               "gate_set_differs",
            );
         }
         // Each grafted row filter must also bind on the LIVE entry point as
         // live proves it. The routed compile re-roots the source on a
         // stored table, where a field the author's `extend` chain redefines
         // (renames away, or excepts and re-adds) is a plain stored column of
         // the same name, so the proof on the routed compile alone would
         // admit a filter live refuses (`redefined_field`).
         const rebound = live
            ? await this.graftsBindOnLive(
                 live,
                 runnable,
                 request.givens ?? {},
                 request.callerRegion,
              )
            : true;
         // Live's own denial, in live's words, when live would refuse it.
         if (rebound instanceof AccessDeniedError) throw rebound;
         if (rebound === false) {
            await this.denyRoutedPastGate(
               compiled.runnable,
               "gate_rebinds_live",
            );
         }
      }
      // Model semantics, not authorization: checked under the bypass too.
      if (request.reprovesGivenTerms) {
         const [expected, written] = await Promise.all([
            live ? this.runTargetGivenTerms(live) : undefined,
            this.runTargetGivenTerms(compiled.runnable),
         ]);
         if (!expected || !written || !sameGivenTerms(expected, written)) {
            await this.denyGivenTermsDiffer(compiled.runnable);
         }
      }
      // The compile that runs: live, or the served copy when it answers.
      await this.assertNoArrayQueryJoin(runnable);
      if (request.ceiling && !request.bypassAuthorize) {
         const source = await request.ceiling.source(governed);
         for (const target of await this.ceilingTargets(
            request.ceiling,
            compiled,
            runnable,
         )) {
            await this.assertWithinCarriesCeiling(
               request.ceiling.audit,
               target.compile,
               runnable,
               source,
               request.givens,
               request.callerRegion,
               target.servedCopy,
            );
         }
      }
      return {
         runnable: governed,
         decision: {
            enforced: this.enforcedGatesByRunnable.get(runnable),
            grafts: this.rowLevelFilteredRunnables.get(runnable) ?? [],
         },
      };
   }

   /**
    * Govern a BUILD's query: SQL that fills a table for every caller (an
    * extract over a stored source, `ModelServing.compileStoredRoute`), so
    * there are no givens and no caller to decide a gate for. It FAILS CLOSED
    * and grafts nothing: a query whose run target carries any gate
    * (`#(access_filter)` or `#(authorize)`, own, inherited or on a
    * derivation's base), whose gate walk cannot decide, or whose compile
    * reads a given or cannot say which, is refused with
    * {@link BuildQueryCallerDependentError}. Otherwise the routed runnable
    * comes back as is, branded a `BuildRunnable`, which only
    * `./build_statement.ts` turns into SQL. The planner's
    * own refusal of such a query (`extract-caller-dependent`) is the early
    * one; this is the backstop that holds whatever the planner missed.
    */
   public async governBuild(
      compiled: CompiledQuery,
   ): Promise<BuildRunnable<QueryMaterializer>> {
      return this.decideBuild(
         compiled.runnable,
         compiled.live ?? compiled.runnable,
      );
   }

   /** {@link governBuild}'s decision: the governor's one build brand. */
   private async decideBuild(
      runnable: QueryMaterializer,
      live: QueryMaterializer,
   ): Promise<BuildRunnable<QueryMaterializer>> {
      const label = async () =>
         (await this.resolveAuthorizeSourceFromRunnable(live)) ?? "its query";
      // Route-blind and fail-closed, as the router's veto: any gate, on the
      // LIVE compile, where the author's annotations are.
      const veto = await this.rowLevelGateVeto(live);
      if (veto !== "none") {
         throw new BuildQueryCallerDependentError(
            veto === "unproven" ? "unproven" : "gate",
            await label(),
         );
      }
      // Both compiles: a routed form writes terms of its own (a rollup's
      // variant writes back the given-reading terms its build left out).
      for (const compile of runnable === live ? [live] : [live, runnable]) {
         let usage: string[] | undefined;
         try {
            usage = queryGivenUsageIds(await compile.getPreparedQuery());
         } catch {
            usage = undefined;
         }
         if (usage === undefined) {
            throw new BuildQueryCallerDependentError("unproven", await label());
         }
         if (usage.length > 0) {
            throw new BuildQueryCallerDependentError("given", await label());
         }
      }
      return mintBuildRunnable(runnable);
   }

   /**
    * Deny a routed answer that {@link GovernRequest.routedPastEntryPointGate}
    * could not re-prove; opaque to the caller, like every gate denial.
    */
   private async denyRoutedPastGate(
      routed: QueryMaterializer,
      why:
         | "no_graft_scope"
         | "no_gate_found"
         | "gate_set_differs"
         | "derivation_base_row_gate"
         | "gate_rebinds_live",
   ): Promise<never> {
      const source = await this.resolveAuthorizeSourceFromRunnable(routed);
      recordRowLevelGateDecision("denied_by_gate", "entry_point");
      logger.warn(
         "A routed answer past an entry-point gate could not be re-proven on its own compile; denying",
         { modelPath: this.modelPath, source, why },
      );
      throw AccessDeniedError.forSource(source ?? "unknown");
   }

   /**
    * Whether every row filter grafted on a routed answer binds on the LIVE
    * entry point to the field it was written against, by the proof live
    * runs on its own graft ({@link assertGraftedGatesBind}): the live run
    * target as the model compiled it is both the entry point and the site.
    * A caller-join graft, and one landed on a derivation's base (refused
    * routed above), are not entry-point grafts. `true` when every one binds;
    * live's own denial when the model's text rebinds one
    * ({@link modelRebindDenial}, `redefined_field`); `false` for anything
    * else that fails or cannot be read.
    */
   private async graftsBindOnLive(
      live: QueryMaterializer,
      routed: QueryMaterializer,
      givens: Record<string, GivenValue>,
      region: CallerRegion | undefined,
   ): Promise<boolean | AccessDeniedError> {
      const grafts = (this.rowLevelFilteredRunnables.get(routed) ?? []).filter(
         (g) => !g.callerJoinPath,
      );
      if (grafts.length === 0) return true;
      if (grafts.some((g) => g.landing !== undefined)) return false;
      let struct: SourceDef | undefined;
      let site: SourceDef | undefined;
      let modelDef: ModelDef | undefined;
      try {
         const resolved = await this.resolveRunTargetStruct(live);
         struct = resolved.struct;
         site = resolved.compositeResolvedSourceDef ?? resolved.struct;
         modelDef = resolved.modelDef;
      } catch {
         return false;
      }
      if (!site || !modelDef) return false;
      for (const { graftTarget, condition, label } of grafts) {
         // The live graft target, when the name is the live run target's
         // (or its resolved composite member's) own; else the run target.
         const named = modelDef.contents[graftTarget];
         const entryPoint =
            named &&
            isSourceDef(named) &&
            [struct, site].some((s) => s?.sourceID === named.sourceID)
               ? named
               : site;
         try {
            assertGraftedGateBindsToDeclaringSource(
               entryPoint,
               site,
               condition,
               modelDef,
               this.siblingModelDefResolver,
            );
         } catch {
            const refusal = graftedGateRebindByModel(
               entryPoint,
               site,
               condition,
               modelDef,
               this.siblingModelDefResolver,
            );
            if (!refusal) return false;
            return (
               this.modelRebindDenial(
                  new ReboundGraft(refusal, label),
                  grafts,
                  givens,
                  region,
               ) ?? false
            );
         }
      }
      return true;
   }

   /**
    * The run target's given-reading `where:` terms, by text, and each of its
    * joins' (a join re-pointed at a stored table must carry its source's);
    * undefined fails closed.
    */
   private async runTargetGivenTerms(
      runnable: QueryMaterializer,
   ): Promise<GivenTerms | undefined> {
      try {
         const { struct } = await this.resolveRunTargetStruct(runnable);
         const own = struct ? givenWhereCodes(struct) : undefined;
         if (!own) return undefined;
         const joins = new Map<string, string[]>();
         for (const f of (struct?.fields ?? []) as {
            join?: unknown;
            name?: string;
            as?: string;
         }[]) {
            if (f.join === undefined) continue;
            const codes = givenWhereCodes(f);
            if (!codes) return undefined;
            joins.set(f.as ?? f.name ?? "", codes);
         }
         return { own, joins };
      } catch {
         return undefined;
      }
   }

   /**
    * Deny a routed answer whose given-reading `where:` terms differ from
    * live's ({@link GovernRequest.reprovesGivenTerms}); opaque to the caller.
    * Not a gate decision, so no gate metric counts it: its error-level log
    * line is the signal.
    */
   private async denyGivenTermsDiffer(
      routed: QueryMaterializer,
   ): Promise<never> {
      const source = await this.resolveAuthorizeSourceFromRunnable(routed);
      logger.error(
         "A routed answer's given-reading where: terms differ from the live query's on its own compile; denying",
         { modelPath: this.modelPath, source },
      );
      throw AccessDeniedError.forSource(source ?? "unknown");
   }

   /**
    * Whether the live entry point carries a row filter read on a `->`
    * derivation's base; undefined gates read as true (fail closed).
    */
   private async liveHasDerivationBaseRowGate(
      live: QueryMaterializer,
   ): Promise<boolean> {
      const walked = await this.entryPointGatesInForce(live);
      if (!walked) return true;
      return walked.some((g) => g.route !== AUTHORIZE_ROUTE && g.baseHops > 0);
   }

   /**
    * The gates governing the LIVE compile would evaluate on its entry point:
    * the walk ({@link entryPointGatesInForce}: own, inherited, a derivation's
    * base, a composite's resolved branch) plus this model's on-disk gates for
    * the run target's name, which {@link probeEntryPointGates} folds in the
    * same way. `undefined` (deny) when the walk cannot read the run target or
    * finds no gate, since a routed answer past a gate implies live has one.
    */
   private async liveEntryPointGateSet(
      live: QueryMaterializer,
   ): Promise<EnforcedGates | undefined> {
      const walked = await this.entryPointGatesInForce(live);
      if (!walked) return undefined;
      const name = await this.resolveAuthorizeSourceFromRunnable(live);
      const onDisk = name ? (this.entryPointGatesBySource.get(name) ?? []) : [];
      const gates = enforcedGatesOf([...walked, ...onDisk]);
      return gates.authorize.length + gates.accessFilter.length === 0
         ? undefined
         : gates;
   }

   /**
    * The graft scope for the query path and the compile-time probe backstop:
    * this model's cumulative (modelDef, modelMaterializer), scoped `"model"`.
    * `undefined` for a compilation-failure placeholder (callers fail closed).
    */
   private defaultGraftScope(): GraftScope | undefined {
      if (!this.modelDef || !this.modelMaterializer) return undefined;
      return {
         modelDef: this.modelDef,
         materializer: this.modelMaterializer,
         cacheScope: "model",
         runtime: this.gateRuntime,
      };
   }

   /**
    * Filter caller-supplied givens down to the ones safe to forward to the
    * real query's `getPreparedResult`/`run`. A caller may supply a value only
    * so a gate carried in from a derivation base can see it, and Malloy does
    * not flatten a `given:` declared more than one import hop away (see
    * `docs/authorize.md`), so forwarding it throws "unknown given".
    *
    * Dropping is safe by invariant: the gate is grafted and evaluated by the
    * same `run()` against this filtered set, and an accepted gate can only
    * reference a given on this model's own surface (`resolveGateShape` rejects
    * `unreachable_given` and re-checks this on every accepted classification).
    *
    * Only drops a name both off the surface ({@link givens}) and referenced by
    * a reachable gate ({@link gateGivenNamesOffSurface}). Any other
    * unknown name still reaches the query and fails closed via Malloy's
    * "unknown given", rather than silently binding a declared default
    * (over-exposure).
    *
    * Dropping is safe only while nothing the query compiles reads the name.
    * When something does (a same-named `where:` given declared elsewhere in
    * the query's closure), dropping would bind that declaration's default, so
    * a name in `queryReadNames` ({@link givenNamesReadByQuery}) is forwarded
    * and Malloy decides: it 400s a name off the entry surface.
    */
   public filterGivensToModelSurface(
      givens: Record<string, GivenValue> | undefined,
      queryReadNames: ReadonlySet<string>,
   ): Record<string, GivenValue> | undefined {
      if (!givens) return givens;
      const filtered: Record<string, GivenValue> = {};
      for (const [name, value] of Object.entries(givens)) {
         const authorizeOnly =
            this.isGateOnlyGivenName(name) && !queryReadNames.has(name);
         if (!authorizeOnly) filtered[name] = value;
      }
      return filtered;
   }

   private isGateOnlyGivenName(name: string): boolean {
      return this.gateGivenNamesOffSurface.has(name);
   }

   /**
    * The given names `runnable`'s compiled query actually reads. Malloy's
    * `_query.givenUsage` says which given ids the query uses (an unused field
    * or join that reads one is not counted); the IR walk maps each id to every
    * name it is spelled with, following name-string `structRef`s (a named
    * query, a same-document source) through the prepared model. A given bound
    * as a source argument is always counted. Pass the runnable BEFORE any gate
    * graft, so a gate's own `$NAME` is not counted as a read.
    *
    * Two over-refusals (a 400 rather than a default) are accepted: an aliased
    * id also spelled by an unused field counts that spelling, because
    * `givenUsage` keeps one `at` per id and matching on it would drop a live
    * read; and an unused join's source argument counts, as in
    * persist_dynamic_terms.ts, because `activeJoins` misses caller joins.
    *
    * Only computed when a supplied given is a drop candidate. A
    * `getPreparedQuery()` throw yields the empty set (drop): the same compile
    * fails at run, and throwing here would put Malloy's compile text ahead of
    * the boundary 404 and the gate 403. A used id the walk cannot name, or IR
    * with no `givenUsage`, forwards every candidate.
    */
   public async givenNamesReadByQuery(
      runnable: { getPreparedQuery(): Promise<unknown> },
      givens: Record<string, GivenValue> | undefined,
   ): Promise<Set<string>> {
      const candidates = Object.keys(givens ?? {}).filter((name) =>
         this.isGateOnlyGivenName(name),
      );
      const names = new Set<string>();
      if (candidates.length === 0) return names;
      let prepared: {
         _query?: { givenUsage?: { id: string }[] };
         _modelDef?: ModelDef;
      };
      try {
         prepared = (await runnable.getPreparedQuery()) as typeof prepared;
      } catch {
         return names;
      }
      const usage = queryGivenUsageIds(prepared);
      if (!usage) {
         for (const name of candidates) names.add(name);
         return names;
      }
      const usedIds = new Set(usage);
      const namedIds = new Set<string>();
      const modelDef = prepared._modelDef ?? this.modelDef;
      // Separate visited sets: a struct seen outside a source argument must
      // still be read again when an argument reaches it.
      const seen = { plain: new Set<object>(), argument: new Set<object>() };
      const worklist: Array<[unknown, boolean]> = [[prepared._query, false]];
      while (worklist.length > 0) {
         const [value, inArgument] = worklist.pop()!;
         if (value === null || typeof value !== "object") continue;
         const visited = inArgument ? seen.argument : seen.plain;
         if (visited.has(value)) continue;
         visited.add(value);
         if (Array.isArray(value)) {
            for (const item of value) worklist.push([item, inArgument]);
            continue;
         }
         const node = value as Record<string, unknown>;
         if (
            node.node === "given" &&
            typeof node.refName === "string" &&
            typeof node.id === "string"
         ) {
            // A source argument binds while the source is built, so
            // `givenUsage` never lists it (see persist_dynamic_terms.ts).
            if (inArgument || usedIds.has(node.id)) names.add(node.refName);
            namedIds.add(node.id);
         }
         for (const [key, child] of Object.entries(node)) {
            const resolved =
               key === "structRef" && typeof child === "string"
                  ? modelDef?.contents[child]
                  : child;
            worklist.push([
               resolved,
               inArgument || key === "arguments" || key === "sourceArguments",
            ]);
         }
      }
      // A used id the walk never met is unnamed, so forward every candidate,
      // unless the model surfaces it: a default chain's ids appear nowhere in
      // the query IR, and a surfaced given is never a drop candidate by name.
      for (const entry of Object.values(modelDef?.contents ?? {})) {
         if (entry.type === "given") namedIds.add(entry.id);
      }
      if ([...usedIds].some((id) => !namedIds.has(id))) {
         for (const name of candidates) names.add(name);
      }
      return names;
   }

   /**
    * Every given name a gate reads, via
    * {@link collectEntryPointGates} rooted at every top-level source — the
    * traversal {@link assertAuthorizedForAllSources} runs per query.
    */
   private computeAuthorizeReferencedGivenNames(): Set<string> {
      const names = new Set<string>();
      const addExprs = (exprs: string[]) => {
         for (const name of gateGivens(exprs)) names.add(name);
      };
      for (const gates of this.allEntryPointGatesBySource.values()) {
         for (const entry of gates) {
            addExprs(entry.exprs);
         }
      }
      return names;
   }

   /**
    * Every top-level source's entry-point gates, keyed by the name a query would
    * enter through (`as || name` — the same key `extractSourcesFromModelDef`
    * uses, so a rename resolves the same way on both sides).
    *
    * `treatAsOwnGate` is true: a gate the source declares itself is probed
    * ambient-first while an inherited one stays `selfContained` (see
    * {@link collectEntryPointGates}). Flattening every gate to ambient-first
    * would let an inherited gate's `$LEVEL` be satisfied by an entry model that
    * declares its own `LEVEL`.
    */
   private computeEntryPointGatesBySource(): Map<string, GateEntry[]> {
      const byName = new Map<string, GateEntry[]>();
      const modelDef = this.modelDef;
      if (!modelDef) return byName;
      for (const entry of Object.values(modelDef.contents)) {
         if (!isSourceDef(entry)) continue;
         const name = (entry as { as?: string }).as ?? entry.name;
         byName.set(
            name,
            this.collectEntryPointGates(entry, modelDef, new Set(), true),
         );
      }
      return byName;
   }

   /** Memoized {@link hasAnyAuthorizeNote}; `undefined` until first asked. */
   private anyAuthorizeNote: boolean | undefined;

   /**
    * Whether this model carries a gate annotation ANYWHERE, so an ungated
    * deployment with pre-aggregation skips a per-query live compile (see
    * `runQuery`'s routing pre-check). See {@link anyAuthorizeNoteIn}.
    */
   public hasAnyAuthorizeNote(): boolean {
      if (this.anyAuthorizeNote !== undefined) return this.anyAuthorizeNote;
      const modelDef = this.modelDef;
      this.anyAuthorizeNote = modelDef ? anyAuthorizeNoteIn(modelDef) : false;
      return this.anyAuthorizeNote;
   }

   /**
    * Runtime authorize gate. Throws `AccessDeniedError` (403) when a gate on
    * `sourceName` denies or cannot be classified; a row-filter gate is deferred
    * to `authorizeAndBindRunnable`, which grafts it. No gate = unrestricted.
    *
    * Fail closed. The 403 names only the source, never the expression, so
    * gate logic is not leaked.
    */
   public async assertAuthorized(
      sourceName: string | undefined,
      givens: Record<string, GivenValue>,
      bypassAuthorize = false,
      /** The scope a row-level gate classifies against; defaults to the
       *  model-wide scope. */
      graftScope: GraftScope | undefined = this.defaultGraftScope(),
      /**
       * `sourceName` is the model's own source whatever caller text can name:
       * one an exported query reads, reached through that query. Otherwise
       * it is read as caller text sees the model (surface_view.ts).
       */
      wholeModel = false,
   ): Promise<void> {
      if (bypassAuthorize) {
         this.noteAuthorizeBypass("source", sourceName);
         return;
      }
      // Gated from the same entry-point walk the compiled backstop uses. Any
      // disagreement is a schema oracle: this runs BEFORE compilation, so a
      // wrongly admitted caller would see compile errors (`'no_such_field' is
      // not defined`) the backstop would have denied.
      const gates = sourceName
         ? (wholeModel
              ? this.allEntryPointGatesBySource
              : this.entryPointGatesBySource
           ).get(sourceName)
         : undefined;
      if (gates) {
         for (const entry of gates) {
            // A row-level gate is enforceable only against a runnable
            // (`authorizeAndBindRunnable`). Deferring it here is not fail-open:
            // every caller either is `authorizeAndBindRunnable` (which enforces
            // this gate later in the same call) or is a pre-compile fast path
            // that an unconditional backstop always follows. A missing
            // `modelDef` rejects like an unresolvable gate.
            const resolution = this.modelDef
               ? await this.resolveGateShape(entry, this.modelDef, graftScope)
               : ({ shape: "rejected", cause: undefined } as const);
            if (resolution.shape === "row_level") continue;
            denyUnlessAdmitted(resolution, givens, entry.label);
         }
         return;
      }
      // Not a declared top-level source: nothing gates it here. A caller
      // cannot reach the warehouse through an inline source without restricted
      // mode refusing it first (see `runQuery`).
   }

   /**
    * What the `#(authorize)` locks on `sourceName` decide for a caller holding
    * `givens`, from the same gate shapes and the same {@link decideLock}
    * {@link assertAuthorized} uses, so discovery and the query route cannot
    * disagree. Row filters scope rows, not schema, and are skipped. A gate the
    * load could not resolve is `"unresolvable"`, as the query would refuse it.
    *
    * `secureOnly`: a term on a given that is not `#(secure)` counts as
    * admitted. Discovery passes it, since a caller can send any value for a
    * plain given; it decides on what the trusted tier set.
    */
   public async lockOutcome(
      sourceName: string,
      givens: Readonly<Record<string, GivenValue>>,
      options: { secureOnly?: boolean } = {},
   ): Promise<LockOutcome> {
      if (this.entryPointGatesUnresolved) return "unresolvable";
      const gates = this.entryPointGatesBySource.get(sourceName);
      if (!gates) return "admit";
      const modelDef = this.modelDef;
      if (!modelDef) return "unresolvable";
      const secure = new Set(
         (this.givens ?? [])
            .filter((g) => g.secure === true)
            .map((g) => g.name),
      );
      const assumeAdmitted = options.secureOnly
         ? (name: string) => !secure.has(name)
         : undefined;
      for (const entry of gates) {
         const resolution = await this.resolveGateShape(
            entry,
            modelDef,
            this.defaultGraftScope(),
         );
         if (resolution.shape === "row_level") continue;
         if (resolution.shape === "rejected") return "unresolvable";
         const outcome = decideLock(
            resolution.condition.e,
            (id) => resolution.givenNamesById.get(id),
            givens,
            assumeAdmitted,
         );
         if (outcome !== "admit") return outcome;
      }
      return "admit";
   }

   /**
    * Counter + audit line for one skipped gate evaluation. Both places a
    * bypass can be honoured ({@link assertAuthorized} and
    * {@link authorizeAndBindRunnable}) funnel here, so this is the complete
    * audit surface. Identifiers go on the log line, not counter labels (see
    * {@link recordAuthorizeBypass}); the router's audit line carries
    * environment/organization and joins on package + model.
    */
   private noteAuthorizeBypass(
      entryPoint: AuthorizeBypassEntryPoint,
      sourceName: string | undefined,
   ): void {
      recordAuthorizeBypass(entryPoint);
      logger.info("authorize bypass", {
         entryPoint,
         sourceName: sourceName ?? "(query)",
         modelPath: this.modelPath,
         packageName: this.packageName,
      });
   }

   /**
    * Gate a compiled query on its ENTRY POINT: the run target's own
    * `#(authorize)`, gates it carries from what it derives from (`extend` /
    * query-source derivation), and, for a composite, the member branch Malloy
    * resolved. Semantics are AND across all collected gates and within each
    * source's expression list.
    *
    * A join the model AUTHOR wrote is NOT gated: a gate means "who may query
    * THIS source", so an author who joins sensitive data into an ungated source
    * has published it. A join the CALLER wrote is gated like an extra run
    * target when `options.callerRegion` locates caller text (`./caller_joins`).
    *
    * Runs unconditionally, so a gate inherited from a non-top-level base is
    * never skipped.
    */
   public async assertAuthorizedForAllSources(
      runnable: { getPreparedQuery(): Promise<unknown> },
      givens: Record<string, GivenValue>,
      bypassAuthorize = false,
      options?: { checkOnly?: boolean; callerRegion?: CallerRegion },
   ): Promise<CheckedRunnable> {
      // There is no runnable to swap in: a row-level gate denies here rather
      // than admitting unfiltered, unless check-only. The caller's joins are
      // found in this same runnable (`live`). What comes back is a
      // CheckedRunnable either way: never run, `/compile`'s SQL at most.
      const request = {
         givens,
         bypassAuthorize,
         compileCallerText: options?.callerRegion?.text,
         callerRegion: options?.callerRegion,
      };
      const compiled = {
         runnable: runnable as QueryMaterializer,
         live: runnable as QueryMaterializer,
      };
      if (options?.checkOnly) return this.check(request, compiled);
      const { runnable: governed } = await this.govern(request, compiled);
      return mintCheckedRunnable(callerMaterializer(governed));
   }

   /**
    * The entry-point gate walk shared by {@link assertAuthorizedForAllSources}
    * and {@link authorizeAndBindRunnable}: gate the run target's own source
    * name ({@link assertAuthorized}), then collect every gate reachable from
    * the compiled run-target `SourceDef` as an entry point (see
    * {@link assertAuthorizedForAllSources} for what that covers). This is the
    * audited answer to "which gate applies"; callers differ only in how they
    * enforce it.
    *
    * Joined sources are NOT collected: an author join carries no gate, and a
    * caller join is gated by {@link probeCallerJoinGates}.
    */
   private async collectAuthorizeEntryPointGates(
      runnable: { getPreparedQuery(): Promise<unknown> },
      givens: Record<string, GivenValue>,
      /** The scope a row-level gate grafts against; also forwarded to
       *  `assertAuthorized` so both classify in the same scope. */
      graftScope: GraftScope | undefined,
      options: {
         /** Skip the gate keyed on the run target's own SOURCE NAME, keeping
          *  only the gates readable from the compiled ModelDef. Set by
          *  {@link assertAuthorizedFromCompiledRunnable} for a `/compile` of a
          *  path with no cached Model, where the source name would resolve
          *  against an unrelated file. */
         skipOwnSourceGate?: boolean;
         /** The caller's text at `/compile` append scope; see the fold below. */
         callerText?: string;
      } = {},
   ): Promise<{
      entryPointGates: GateEntry[];
      modelDef: ModelDef | undefined;
      /** The run target's own compiled struct — see `resolveRunTargetStruct`. */
      struct: SourceDef | undefined;
   }> {
      const { skipOwnSourceGate = false, callerText } = options;
      const ownSourceName =
         await this.resolveAuthorizeSourceFromRunnable(runnable);
      // Skipped when this Model is unrelated to the target file (see
      // `assertAuthorizedFromCompiledRunnable`).
      if (!skipOwnSourceGate) {
         await this.assertAuthorized(ownSourceName, givens, false, graftScope);
      }

      const { struct, modelDef, compositeResolvedSourceDef } =
         await this.resolveRunTargetStruct(runnable);
      const seen = new Set<SourceDef>();
      // `struct` IS the run target — its own gate stays ambient-first
      // (`treatAsOwnGate: true`). Not deduped against `assertAuthorized`:
      // every reachable gate is evaluated independently.
      let entryPointGates = this.collectEntryPointGates(
         struct,
         modelDef,
         seen,
         true,
      );
      // A query-local `-> { join_one: ... }` is a caller join, gated by
      // `probeCallerJoinGates` rather than collected here.
      if (compositeResolvedSourceDef && modelDef) {
         // A composite run target resolves to exactly one member branch per
         // query; gate what is reachable from THAT branch, not every member
         // (a locked sibling must not deny an open branch). The branch stands
         // in for the run target, so its gate is ambient-first too.
         //
         // Not a fail-open gap: Malloy's `_resolveCompositeSources` always
         // resolves a composite run target to a concrete member or fails the
         // compile, so `undefined` only means "not a composite".
         entryPointGates.push(
            ...this.collectEntryPointGates(
               compositeResolvedSourceDef,
               modelDef,
               seen,
               true,
               undefined,
               // Identity-subtract `struct`'s (the composite's) own notes —
               // Malloy copies them onto the resolved member's own
               // `blockNotes` by reference; see `collectEntryPointGates`'s
               // `excludeNotes` doc.
               struct ? ownLevelNotes(struct.annotations) : [],
            ),
         );
      }
      // Fold in THIS model's on-disk gates for `ownSourceName`. The walk above
      // read the struct compiled from caller-submitted text (the `/compile`
      // backstop), so a caller who strips `#(authorize)` from that text would
      // otherwise escape; `entryPointGatesBySource` comes from the on-disk
      // model, which caller text cannot edit. Skipped under
      // `skipOwnSourceGate`, where `this` is unrelated to `ownSourceName`.
      //
      // Deduped by CONTENT, not struct identity: a fresh compile never shares
      // identity with `this.modelDef`, so identity dedup would graft the same
      // gate twice. The on-disk entry REPLACES its walk twin because only it
      // resolves as a graft target in the "model" scope; an append-scope
      // `/compile` twin comes from an ephemeral ModelDef and would be rejected,
      // denying a caller who supplied every given. On the ordinary query path
      // both twins resolve to the same target, so the swap is unobservable.
      if (!skipOwnSourceGate && ownSourceName) {
         const onDiskGates = this.entryPointGatesBySource.get(ownSourceName);
         if (onDiskGates) {
            // A separator no label or expression can contain, so
            // `{label: "a b", exprs: []}` cannot key like `{label: "a",
            // exprs: ["b"]}`. Not \0, which makes tools treat this file as
            // binary.
            const SEP = "\x1f";
            const keyOf = (entry: GateEntry): string =>
               `${entry.label}${SEP}${entry.route}${SEP}${entry.exprs.join(SEP)}${SEP}${entry.selfContained}`;
            const byKey = new Map(
               entryPointGates.map((entry) => [keyOf(entry), entry]),
            );
            for (const entry of onDiskGates) {
               byKey.set(keyOf(entry), entry);
            }
            entryPointGates = Array.from(byKey.values());
         }
      }
      if (callerText && !skipOwnSourceGate && ownSourceName) {
         entryPointGates = this.foldRequestDeclaredTwins(
            ownSourceName,
            callerText,
            entryPointGates,
         );
      }
      return { entryPointGates, modelDef, struct };
   }

   /**
    * A run target the caller's own text declared (`source: mine is gated
    * extend {}`, or a derivation through a model named query) has no
    * `modelDef.contents` key to graft onto, so its walk entries classify
    * `rejected` even when the inherited gate admits the caller. Swap each for
    * its on-disk twin on a base the text provably derives from; every other
    * entry stays, so an unexplained gate still denies. Runs on `/query` and
    * `/compile` alike: the landing proof after it decides whether a graft
    * lands, and a twin from a sibling base with identical gate text can graft on
    * the wrong base and be refused there (over-denial, never fail-open).
    */
   private foldRequestDeclaredTwins(
      ownSourceName: string,
      callerText: string,
      walked: GateEntry[],
   ): GateEntry[] {
      if (this.entryPointGatesBySource.has(ownSourceName)) return walked;
      const proof = this.requestChainGates(ownSourceName, callerText);
      if (!proof.proven) return walked;
      return this.swapForOnDiskTwins(
         walked,
         proof.gatesByBase.flatMap(([, gates]) => gates),
      );
   }

   /** Each `walked` entry replaced by the first unused `twins` entry with the same route and expressions. */
   private swapForOnDiskTwins(
      walked: GateEntry[],
      twins: GateEntry[],
   ): GateEntry[] {
      const used = new Set<GateEntry>();
      return walked.map((entry) => {
         const twin = twins.find(
            (t) =>
               !used.has(t) &&
               t.route === entry.route &&
               t.exprs.length === entry.exprs.length &&
               t.exprs.every((expr, i) => expr === entry.exprs[i]),
         );
         if (!twin) return entry;
         used.add(twin);
         return twin;
      });
   }

   /**
    * Gate only from the compiled runnable's own ModelDef, for a /compile of a
    * new path with no cached Model. The prepared query still carries imported
    * sources and their inherited gates, so this closes the missing-model
    * fail-open without borrowing an unrelated file's gate. Check-only: a
    * row-level gate denies.
    */
   public async assertAuthorizedFromCompiledRunnable(
      runnable: { getPreparedQuery(): Promise<unknown> },
      givens: Record<string, GivenValue>,
   ): Promise<CheckedRunnable> {
      return this.check(
         { givens, skipOwnSourceGate: true },
         { runnable: runnable as QueryMaterializer },
      );
   }

   /**
    * The opaque 403 a row-level gate gives when a given it reads went
    * unsupplied, or undefined when none did or no gate was grafted. Opaque on
    * purpose: Malloy's own failure names the missing given, and
    * `docs/authorize.md` promises a denied caller is never told which one.
    * `fallbackLabel` names the source when no caller join's graft owns the
    * missing given.
    *
    * Shared by the prepare-time failure handler and the run-statement count,
    * which must yield to this denial rather than answer 400 first.
    *
    * `gateGivenNames`: the prepare handler passes every name any gate reads (a
    * binding failure already confirmed one is missing); the count passes only
    * this query's own grafts' names, so another source's gate cannot turn its
    * 400 into a 403.
    */
   public unboundGateDenial(
      governed: CallerRunnable,
      givens: Record<string, unknown> | undefined,
      fallbackLabel: string,
      gateGivenNames: Iterable<string>,
   ): AccessDeniedError | undefined {
      const runnable = callerMaterializer(governed);
      if (
         !this.queryHadRowLevelFilterAttached(runnable) ||
         ![...gateGivenNames].some((name) => !(name in (givens ?? {})))
      ) {
         return undefined;
      }
      // A caller join's graft answers under the caller's own alias.
      const unbound = this.rowLevelFilteredRunnables
         .get(runnable)
         ?.find(
            (graft) =>
               graft.callerJoinPath &&
               graft.givenNames.some((name) => !(name in (givens ?? {}))),
         );
      recordRowLevelGateDecision(
         "denied_by_gate",
         unbound ? "caller_join" : "entry_point",
      );
      return AccessDeniedError.forSource(unbound?.label ?? fallbackLabel);
   }

   /**
    * Whether `runnable` (a value {@link authorizeAndBindRunnable} returned) has
    * a row-level `#(access_filter)` filter attached; see
    * {@link rowLevelFilteredRunnables}.
    */
   public queryHadRowLevelFilterAttached(runnable: QueryMaterializer): boolean {
      return this.rowLevelFilteredRunnables.has(runnable);
   }

   /**
    * Collect and evaluate every entry-point gate on `runnable`, as
    * {@link authorizeAndBindRunnable} does before grafting: a lock or rejected
    * gate throws now, and each `row_level` gate is returned (deferred) for the
    * caller to graft.
    *
    * Has no bypass concept, so calling it twice per request (pre- and
    * post-refinement) never double-counts a bypass audit.
    */
   private async probeEntryPointGates(
      runnable: QueryMaterializer,
      givens: Record<string, GivenValue>,
      graftScope: GraftScope | undefined,
      options: {
         skipOwnSourceGate?: boolean;
         callerText?: string;
         /** Graft every row filter at the run target (a routed variant). */
         atRunTarget?: boolean;
      } = {},
      /** Receives every gate that was evaluated and did not deny. */
      evaluated?: GateEntry[],
   ): Promise<RowLevelGraftEntry[]> {
      const { entryPointGates, modelDef } =
         await this.collectAuthorizeEntryPointGates(
            runnable,
            givens,
            graftScope,
            options,
         );

      // Evaluate each gate independently — never dedup by expression text: a
      // non-deterministic gate (e.g. random()) must not be evaluated once and
      // reused.
      const rowLevel: RowLevelGraftEntry[] = [];
      for (const entry of entryPointGates) {
         const resolution = modelDef
            ? await this.resolveGateShape(
                 options.atRunTarget ? { ...entry, baseHops: 0 } : entry,
                 modelDef,
                 graftScope,
              )
            : ({ shape: "rejected", cause: undefined } as const);
         if (resolution.shape === "row_level") {
            rowLevel.push({
               label: entry.label,
               graftTarget: resolution.graftTarget,
               ...(resolution.landing !== undefined
                  ? { landing: resolution.landing }
                  : {}),
               filterText: resolution.filterText,
               condition: resolution.condition,
               givenNames: resolution.givenNames,
            });
            evaluated?.push(entry);
            continue;
         }
         denyUnlessAdmitted(resolution, givens, entry.label);
         evaluated?.push(entry);
      }
      return rowLevel;
   }

   /**
    * The entry-point gates the walk finds in force on `runnable`, without
    * evaluating any: what the bypass path skipped, for its access record.
    * `undefined` when the run target cannot be read.
    */
   private async entryPointGatesInForce(
      runnable: QueryMaterializer,
   ): Promise<GateEntry[] | undefined> {
      try {
         const { struct, modelDef, compositeResolvedSourceDef } =
            await this.resolveRunTargetStruct(runnable);
         if (!modelDef) return undefined;
         const seen = new Set<SourceDef>();
         const gates = this.collectEntryPointGates(
            struct,
            modelDef,
            seen,
            true,
         );
         if (compositeResolvedSourceDef) {
            gates.push(
               ...this.collectEntryPointGates(
                  compositeResolvedSourceDef,
                  modelDef,
                  seen,
                  true,
                  undefined,
                  struct ? ownLevelNotes(struct.annotations) : [],
               ),
            );
         }
         return gates;
      } catch {
         return undefined;
      }
   }

   /**
    * Whether `runnable`'s entry point carries any gate, deciding whether to
    * attempt storage-serve routing at all.
    *
    * Security-relevant, not a performance pre-filter: the serve-shape model
    * carries no annotation bytes, so once routed, nothing downstream —
    * including {@link authorizeAndBindRunnable} — can discover a gate this
    * missed. A false negative is never undone.
    *
    * ROUTE-BLIND ON PURPOSE: `gates` is tested for length, never route. An
    * `#(access_filter)` would serve unfiltered rows and an `#(authorize)` lock
    * would never be decided; narrowing to one route is the bypass.
    *
    * Never calls `assertAuthorized`: a routing decision must not deny or
    * double-count metrics. Uses the same traversal
    * ({@link collectEntryPointGates}) as the authoritative check, over the
    * LIVE struct, and fails closed on any exception.
    */
   public async queryEntryPointHasRowLevelGate(
      runnable: {
         getPreparedQuery(): Promise<unknown>;
      },
      /** Where caller text sits, so a caller join into a gated source counts. */
      callerRegion?: CallerRegion,
   ): Promise<boolean> {
      return (await this.rowLevelGateVeto(runnable, callerRegion)) !== "none";
   }

   /**
    * {@link queryEntryPointHasRowLevelGate}, saying which gate it found:
    * `entry_point` when only the run target's own chain is gated, so a
    * routed shape that keeps the author's gates (the served copy, R3) can
    * have them grafted and proven by `govern()`; `caller_join` when a caller
    * join reaches a gated source, which `govern()` refuses on any routed
    * compile (`routed_past_caller_join_gate`); `derivation_base` when the
    * run target inherits a row filter through `->`, which filters the
    * derivation's base before it runs, so no stored table of the
    * derivation's output can answer it; `unproven` when the walk could not
    * decide. Only `entry_point` may let a routed shape through.
    */
   public async rowLevelGateVeto(
      runnable: {
         getPreparedQuery(): Promise<unknown>;
      },
      callerRegion?: CallerRegion,
   ): Promise<
      "none" | "entry_point" | "caller_join" | "derivation_base" | "unproven"
   > {
      try {
         const { struct, modelDef, compositeResolvedSourceDef } =
            await this.resolveRunTargetStruct(runnable);
         // "Cannot tell", like the catch below: `resolveRunTargetStruct`
         // swallows a live compile failure as `modelDef: undefined`, while the
         // annotation-free serve shape may still compile and answer from
         // unfiltered rows.
         if (!modelDef) return "unproven";
         const seen = new Set<SourceDef>();
         const gates = this.collectEntryPointGates(
            struct,
            modelDef,
            seen,
            true,
         );
         if (compositeResolvedSourceDef) {
            gates.push(
               ...this.collectEntryPointGates(
                  compositeResolvedSourceDef,
                  modelDef,
                  seen,
                  true,
                  undefined,
                  // Identity-subtract `struct`'s own notes — see
                  // `collectAuthorizeEntryPointGates`'s identical exclusion
                  // and `collectEntryPointGates`'s `excludeNotes` doc.
                  struct ? ownLevelNotes(struct.annotations) : [],
               ),
            );
         }
         if (gates.some((g) => g.route !== AUTHORIZE_ROUTE && g.baseHops > 0)) {
            return "derivation_base";
         }
         const entryGated = gates.length > 0;
         if (!callerRegion) return entryGated ? "entry_point" : "none";
         // The serve shape carries no annotation for a caller join's gate
         // either, so the same route-blind question is asked of each one,
         // even when the entry point is gated too: the served copy may answer
         // past an entry-point gate, never past a caller join's.
         const callerJoins = await this.resolvedCallerJoins(
            runnable,
            callerRegion,
         );
         if (!callerJoins) return "unproven";
         // Compiled names, so the whole map: see `probeCallerJoinGates`.
         const gated = (name: string) =>
            (this.allEntryPointGatesBySource.get(name)?.length ?? 0) > 0;
         const joinGated = callerJoins.some(
            ({ resolution, compiledModelDef }) =>
               resolution.kind === "unproven" ||
               Array.from(resolution.names).some(gated) ||
               resolution.callerSources.some(
                  (source) =>
                     !source.chain.proven ||
                     source.chain.terminals.some(gated) ||
                     this.collectEntryPointGates(
                        source.struct as unknown as SourceDef,
                        compiledModelDef,
                        new Set<SourceDef>(),
                        true,
                     ).length > 0,
               ),
         );
         return joinGated ? "caller_join" : entryGated ? "entry_point" : "none";
      } catch {
         // Fail closed: a false positive costs a live query; a false negative
         // serves unfiltered rows with nothing downstream to catch it.
         return "unproven";
      }
   }

   /**
    * Deny a request that enters a gated source through a derivation the
    * REQUEST ITSELF declared, when the entry-point walk collected no gate for
    * the entry point actually being run.
    *
    * The dimension form of `#(authorize)` is enforced by grafting `where:
    * \`<name>\`` onto the entry BY NAME, so a request-declared `source: mine is
    * X extend { except: authorized }` (or an `accept:` omitting it) presents IR
    * with no gate, which would also un-block storage/pre-aggregation routing.
    *
    * The run target comes from the COMPILED query
    * ({@link resolveAuthorizeSourceFromRunnable}): Malloy runs the LAST `run:`,
    * reads around comments and resolves `query:` indirection, so a text scan
    * would err in both directions.
    *
    * The default is DENY: an ephemeral entry point (not a `modelDef.contents`
    * key) is admitted only when {@link requestChainProvesUngated} positively
    * proves a chain to model-declared ungated sources. Asking the inverse
    * question made every divergence between the scan and Malloy's grammar
    * (comments, string literals, backtick names, parenthesised bases,
    * non-ASCII names) a full bypass; with deny as default it costs an
    * over-denial.
    *
    * The derivation chain must be read from text because the IR does not keep
    * one: an ad-hoc `source: mine is X extend {…}` compiles to a self-reference
    * with no `referenceID`, identical for `except: authorized`, `extend {}` and
    * an ungated sibling. "Reads the same relation as a gated source" is wrong
    * too: ungated siblings usually read the same table. The scan is hardened
    * ({@link stripMalloyCommentsAndLiterals}, Unicode identifiers, parameter
    * lists, parenthesised bases) and over-collects edges, which is safe.
    *
    * Known safe over-denials: derivations over `compose(...)` or a
    * parameterised source. Raw `connection.table(...)`/`.sql(...)` never
    * reaches here (restricted mode refuses it).
    *
    * A MODEL-declared derivation that drops the gate field keeps its documented
    * fail-open (`docs/authorize.md`); this does not narrow it. Request-declared
    * shapes that KEEP the gate field already deny (no graft target for an
    * ephemeral entry), which is why this is the cannot-attach 403 rather than
    * zero rows.
    */
   private async assertRequestDeclaredEntryPointIsNotLaundered(
      runnable: QueryMaterializer,
      query: string,
      givens: Record<string, GivenValue>,
      graftScope: GraftScope | undefined,
      /** Receives every gate that was evaluated and admitted. */
      evaluated?: GateEntry[],
   ): Promise<void> {
      // Nothing to launder unless this model actually declares a gate.
      if (!this.declaresAnyGate()) return;
      const entryPoint =
         await this.resolveAuthorizeSourceFromRunnable(runnable);
      // An unresolvable target did not compile and returns no rows; the
      // compiler's diagnostic is the right answer, not a 403.
      if (!entryPoint) return;
      // A key here means the author declared the source, and its gates were
      // already folded in by name.
      if (this.entryPointGatesBySource.has(entryPoint)) return;
      // So does an exported named query's own base, hidden or not: `run: q ->
      // {…}` compiles to it, and the text cannot redefine what `q` reads.
      if (this.runsExportedQueryOver(entryPoint, query)) return;
      // A re-rooted extract target reads its copy, which no gate covers.
      if (this.host.isExtractTable?.(entryPoint)) return;
      // Ephemeral: denied unless the chain is positively proven.
      const proof = this.requestChainGates(entryPoint, query);
      if (proof.proven) {
         // Every gated base reached must be a lock this caller satisfies: a
         // lock is decided, not attached, so the alias has nothing to strip.
         // A row filter has no graft target on an ephemeral entry, so it is
         // refused rather than silently dropped.
         for (const [base, gates] of proof.gatesByBase) {
            for (const entry of gates) {
               const resolution = this.modelDef
                  ? await this.resolveGateShape(
                       entry,
                       this.modelDef,
                       graftScope,
                    )
                  : ({ shape: "rejected", cause: undefined } as const);
               if (resolution.shape === "row_level") {
                  this.denyLaunderedEntryPoint(
                     entryPoint,
                     "row_filter_not_graftable",
                     base,
                  );
               }
               // Labelled with the ephemeral entry point, not the gated base.
               denyUnlessAdmitted(resolution, givens, entryPoint);
               evaluated?.push(entry);
            }
         }
         return;
      }
      this.denyLaunderedEntryPoint(entryPoint, proof.reason, proof.at);
   }

   /** {@link requestChainProvesUngated} over `text`, plus the on-disk gates of each gated base it reached. */
   private requestChainGates(
      entryPoint: string,
      text: string,
   ):
      | {
           proven: true;
           gatesByBase: ReadonlyArray<readonly [string, GateEntry[]]>;
        }
      | { proven: false; reason: "chain_not_established"; at: string } {
      const proof = this.requestChainProvesUngated(
         entryPoint,
         buildDerivationBaseMap(text),
      );
      if (!proof.proven) return proof;
      return {
         proven: true,
         gatesByBase: proof.gatedBases.map(
            (base) =>
               [base, this.allEntryPointGatesBySource.get(base) ?? []] as const,
         ),
      };
   }

   /**
    * Decide, before compiling, every lock reachable from an entry point THIS
    * REQUEST declared — `/compile` at file and package scope, where the text
    * is the author's whole file and is not compiled in restricted mode.
    *
    * Throws on a refused lock. A source the text declares but never runs has
    * no runnable, so this walk is the only check it gets. Unbounded on purpose
    * (every declared name may be a root, so a cap would skip locked aliases);
    * `seen` bounds the work to the text's edge count.
    */
   private async assertLocksOnRequestDeclaredBases(
      entryPoint: string,
      query: string,
      givens: Record<string, GivenValue>,
      bypassAuthorize?: boolean,
   ): Promise<void> {
      if (!this.declaresAnyGate()) return;
      const basesOf = buildDerivationBaseMap(query);
      const seen = new Set<string>();
      // With no run target, every name the text declares is a root.
      const worklist = entryPoint ? [entryPoint] : [...basesOf.keys()];
      for (let i = 0; i < worklist.length; i++) {
         const name = worklist[i];
         if (seen.has(name)) continue;
         seen.add(name);
         if (this.entryPointGatesBySource.has(name)) {
            try {
               // Names a source the request's own text derives from, so
               // reporting it back tells the caller nothing they did not write.
               await this.assertAuthorized(name, givens, bypassAuthorize);
            } catch (error) {
               // Convert here, on the base actually gated: a hidden one must be
               // a 404, not a 403 naming it, and callers' conversions cannot
               // see through this alias.
               if (error instanceof AccessDeniedError) {
                  this.refuseGatedNameAsBoundary(name);
               }
               throw error;
            }
            continue;
         }
         for (const base of basesOf.get(name) ?? []) worklist.push(base);
      }
   }

   /** The one refusal for a request-declared entry point, and its audit line. */
   private denyLaunderedEntryPoint(
      entryPoint: string,
      reason: string,
      at: string,
   ): never {
      recordRowLevelGateDecision("denied_by_gate");
      logger.debug(
         "Request-declared entry point in a gated model is not provably ungated; denying",
         { modelPath: this.modelPath, entryPoint, reason, at },
      );
      // Names the compiled entry point the request itself declared — never the
      // gate's column, nor which gated source it may have reached.
      throw AccessDeniedError.forSource(entryPoint);
   }

   /** Memo for {@link declaresAnyGate}. */
   private declaresAnyGateMemo?: boolean;

   /**
    * Whether ANY source in this model carries an entry-point gate. Not
    * `entryPointGatesBySource.size > 0` (every source has a key).
    */
   public declaresAnyGate(): boolean {
      this.declaresAnyGateMemo ??=
         this.entryPointGatesUnresolved ||
         Array.from(this.allEntryPointGatesBySource.values()).some(
            (gates) => gates.length > 0,
         );
      return this.declaresAnyGateMemo;
   }

   /**
    * Whether the request's own declarations establish that `entryPoint` — an
    * EPHEMERAL entry point, already known not to be a model-declared source —
    * derives only from model-declared UNGATED sources.
    *
    * This is a PROOF, and its absence denies. Every name reached must resolve
    * to a model-declared source (a terminal; gated ones are returned for the
    * caller to decide) or to a readable declaration to keep following. Any
    * other name — unreadable grammar, or never declared — ends the walk
    * unproven. That direction makes the `./query_text` patterns non-critical:
    * a divergence from Malloy's grammar costs an over-denial, never a
    * laundered read. Over-collected edges can likewise only deny.
    */
   private requestChainProvesUngated(
      entryPoint: string,
      basesOf: Map<string, Set<string>>,
   ):
      | { proven: true; gatedBases: readonly string[] }
      | {
           proven: false;
           reason: "chain_not_established";
           at: string;
           gatedBases?: undefined;
        } {
      // A chain past the name budget is not a real derivation, and stops on
      // the deny side; a model-declared source ends its branch without
      // following the AUTHOR's own derivations, which keeps the documented
      // model-authored fail-open intact.
      const chain = derivationTerminals(
         entryPoint,
         basesOf,
         (name) => this.entryPointGatesBySource.has(name),
         REQUEST_CHAIN_MAX_NAMES,
         (name) => this.modelQuerySource(name),
         // An exported named query's own base may be off the caller's
         // surface; its gates apply through the derivation all the same (#1161).
         (name) => this.allEntryPointGatesBySource.has(name),
      );
      if (!chain.proven) {
         return {
            proven: false,
            reason: "chain_not_established",
            at: chain.at,
         };
      }
      // A gated base does not disprove the chain: an admitting LOCK leaves
      // nothing to launder. The caller denies anything else.
      return {
         proven: true,
         gatedBases: chain.terminals.filter(
            (name) =>
               (this.allEntryPointGatesBySource.get(name)?.length ?? 0) > 0,
         ),
      };
   }

   /**
    * The compiles the `#(carries)` ceiling is read on, in order. Live (or the
    * governed runnable, when there is no separate live compile) unless the
    * served copy answered. When it did, the served copy's own compile (the
    * routed runnable, before any graft, as the live check reads the live
    * compile before any graft), and live as well whenever live compiles: a
    * live compile that does not compile has nothing to read, and is never
    * what answers. A served-copy claim with no separate routed compile is
    * not one: the live compile is what runs, so it is read.
    */
   private async ceilingTargets(
      ceiling: NonNullable<GovernRequest["ceiling"]>,
      compiled: CompiledQuery,
      governed: QueryMaterializer,
   ): Promise<{ compile: QueryMaterializer; servedCopy: boolean }[]> {
      const { live } = compiled;
      if (
         ceiling.answeredBy !== "served_copy" ||
         !live ||
         compiled.runnable === live
      ) {
         return [{ compile: live ?? governed, servedCopy: false }];
      }
      const served = { compile: compiled.runnable, servedCopy: true };
      let liveCompiles = true;
      try {
         await live.getPreparedQuery();
      } catch {
         liveCompiles = false;
      }
      return liveCompiles
         ? [{ compile: live, servedCopy: false }, served]
         : [served];
   }

   /**
    * Refuse a query that joins a source inside a query on an array, in a
    * model that governs access: no check here can follow what that join
    * reads, so a gate or a `#(carries)` it reaches would pass unseen and the
    * access record would miss it. A model's own such join refuses its load
    * (`Package.formatArrayQueryJoins`), so this is one the caller wrote, in
    * the query or in a source it declares. After the gates, so a caller a
    * gate refuses is refused as one.
    */
   private async assertNoArrayQueryJoin(
      runnable: QueryMaterializer,
   ): Promise<void> {
      if (!governsAccess(this.modelDef)) return;
      let prepared: Awaited<ReturnType<typeof readPreparedQuery>>;
      try {
         prepared = await readPreparedQuery(runnable);
      } catch {
         // No query to read (a compile with no final `run:`): nothing runs.
         return;
      }
      const joins = [
         prepared.query,
         resolveStructRef(prepared.structRef, prepared.modelDef),
         prepared.compositeResolvedSourceDef,
      ].flatMap((root) => arrayQueryJoins(root));
      const refusal = arrayQueryJoinRefusal("This query", joins);
      if (refusal) throw new BadRequestError(refusal);
   }

   /**
    * Refuse a query whose entry carries a `#(carries)` ceiling when it reads a
    * field past it, so a source's list holds for what a caller reads and not
    * only for what the author declared. The entry's ceiling is read off the
    * compiled struct, so a source a caller declares over a carried one keeps
    * it. A `bad_request` record names the reads.
    */
   private async assertWithinCarriesCeiling(
      audit: QueryAudit,
      live: QueryMaterializer,
      bound: QueryMaterializer,
      source: string | undefined,
      givens: Record<string, GivenValue> | undefined,
      region: CallerRegion | undefined,
      /**
       * `live` is the served copy's compile: its own model is the one read,
       * and a ceiling declared only there still counts.
       */
      servedCopy = false,
   ): Promise<void> {
      // Only a model that declares a ceiling pays for reading the query.
      if (!servedCopy && !modelDeclaresCarries(this.modelDef)) return;
      const prepared = await readPreparedQuery(live);
      const modelDef = servedCopy
         ? prepared.modelDef
         : (prepared.modelDef ?? this.modelDef);
      if (
         servedCopy &&
         modelDef &&
         !modelDeclaresCarries(this.modelDef) &&
         !modelDeclaresCarries(modelDef)
      ) {
         return;
      }
      let refusal: string | undefined;
      try {
         const joins = region
            ? ((await this.resolvedCallerJoins(live, region)) ?? []).map(
                 (r) => r.callerJoin.join,
              )
            : [];
         // The served copy's compile without its own model cannot be read
         // against anything: refused rather than read against live's.
         refusal =
            servedCopy && !modelDef
               ? "this query's source cannot be read completely"
               : ceilingRefusal(modelDef, prepared.query, joins);
      } catch (err) {
         if (!(err instanceof CallerJoinWalkError)) throw err;
         refusal = "this query's joins cannot be read completely";
      }
      if (!refusal) return;
      try {
         audit.summary = await summarizeQueryAccess({
            runnable: live,
            modelDef: this.modelDef,
            enforced: this.enforcedGatesByRunnable.get(bound),
            apiSources: this.sources,
            modelGivens: this.givens,
            source,
            givens,
            bypassAuthorize: false,
            grafts: this.rowLevelFilteredRunnables.get(bound) ?? [],
            rowCount: 0,
         });
      } catch (err) {
         logger.debug("Access summary unavailable", {
            modelPath: this.modelPath,
            error: (err as Error).message,
         });
      }
      throw new BadRequestError(refusal);
   }

   /**
    * Whether the `run:` Malloy executes (the last) in `query` names an
    * exported named query whose own base is `source`: `run: q -> {…}` compiles
    * to that base, which may be off the surface (#1161).
    */
   public runsExportedQueryOver(source: string, query: string): boolean {
      const last = extractRunTargets(query).at(-1);
      if (!last || last.connectionCall || !this.isCuratedQuery(last.name)) {
         return false;
      }
      return this.modelQuerySource(last.name) === source;
   }

   /** Memo for {@link authoredStages}. */
   private authoredStagesMemo?: Map<string, Set<string>>;

   /**
    * Every first stage the author wrote, keyed by the `sourceID` of the source
    * it reads, as compared by
    * {@link assertHiddenBasesReadOnlyThroughAuthoredStages}: each query node
    * (a `structRef` with a `pipeline`) anywhere in the on-disk model. Keyed so
    * a stage passes only over the source it was written over. Query text has
    * no way to move an authored stage onto another source (`+` and `->` both
    * keep the query's own base, and a stage the caller writes carries its own
    * locations), so the key holds by construction rather than by a case a
    * spec can build.
    */
   private authoredStages(): Map<string, Set<string>> {
      if (this.authoredStagesMemo) return this.authoredStagesMemo;
      const contents = this.modelDef?.contents ?? {};
      const stages = new Map<string, Set<string>>();
      const seen = new Set<object>();
      const stack: unknown[] = [contents];
      while (stack.length > 0) {
         const node = stack.pop();
         if (!node || typeof node !== "object" || seen.has(node)) continue;
         seen.add(node);
         const { structRef, pipeline } = node as IrQueryLike;
         if (structRef !== undefined && Array.isArray(pipeline)) {
            const source = sourceIdOf(structRef, contents);
            const first = stageKey(pipeline[0]);
            if (source && first) {
               let forSource = stages.get(source);
               if (!forSource) stages.set(source, (forSource = new Set()));
               forSource.add(first);
            }
         }
         for (const child of Object.values(node)) stack.push(child);
      }
      this.authoredStagesMemo = stages;
      return stages;
   }

   /**
    * The compiled check that an exported named query is only ever run as
    * written (#1161). Query text may run `q -> { … }` or derive from `q`, and
    * the compiled query then reads q's own base, which may be hidden; but
    * `q + { … }` refines q's own stage against that base, which would read any
    * field the surface hides. So every query node the caller's compile holds
    * over a hidden source that an exported query reads must start with a
    * stage the author wrote, unrefined: a refusal is the boundary's 404. Inert
    * when the boundary is.
    */
   public async assertHiddenBasesReadOnlyThroughAuthoredStages(runnable: {
      getPreparedQuery(): Promise<unknown>;
   }): Promise<void> {
      const { mode, exploresDeclared } = this.queryBoundary;
      if (mode === "all" || !exploresDeclared) return;
      const onDisk = this.modelDef?.contents;
      if (!onDisk) return;
      let view: Awaited<ReturnType<typeof readPreparedQuery>>;
      try {
         view = await readPreparedQuery(runnable);
      } catch {
         // A query that does not compile is refused on that compile.
         return;
      }
      // Only the sources an exported query reads are reachable this way.
      const exportedBases = new Set(
         (this.queries ?? [])
            .filter((q) => q.name !== undefined && this.isCuratedQuery(q.name))
            .map((q) => q.sourceName)
            .filter((name): name is string => typeof name === "string"),
      );
      if (exportedBases.size === 0) return;
      const compiled = view.modelDef?.contents ?? {};
      // The on-disk source a name or struct is, when it is one: a caller's
      // own declaration under a hidden name is not.
      const declared = (ref: unknown): string | undefined => {
         const struct =
            typeof ref === "string" ? (compiled[ref] ?? onDisk[ref]) : ref;
         if (!struct || typeof struct !== "object") return undefined;
         const { as, name, sourceID } = struct as {
            as?: unknown;
            name?: unknown;
            sourceID?: unknown;
         };
         const key = typeof ref === "string" ? ref : (as ?? name);
         if (typeof key !== "string") return undefined;
         const own = onDisk[key] as { sourceID?: unknown } | undefined;
         return own && own.sourceID === sourceID ? key : undefined;
      };
      const seen = new Set<object>();
      const stack: unknown[] = [view.query];
      while (stack.length > 0) {
         const node = stack.pop();
         if (!node || typeof node !== "object" || seen.has(node)) continue;
         seen.add(node);
         const { structRef, pipeline } = node as IrQueryLike;
         if (structRef !== undefined && Array.isArray(pipeline)) {
            const base = declared(structRef);
            if (
               base !== undefined &&
               exportedBases.has(base) &&
               !this.host.isCuratedSource(base) &&
               !this.authoredStages()
                  .get(sourceIdOf(base, onDisk) ?? "")
                  ?.has(stageKey(pipeline[0]) ?? "")
            ) {
               throw this.notQueryable(
                  "Query target is not queryable.",
                  true,
                  "source",
                  base,
               );
            }
         }
         for (const [key, child] of Object.entries(node)) {
            // A caller's own declaration, named by string, is read too; an
            // on-disk one is the author's.
            if (
               key === "structRef" &&
               typeof child === "string" &&
               declared(child) === undefined
            ) {
               stack.push(compiled[child]);
               continue;
            }
            stack.push(child);
         }
      }
   }

   private modelQuerySource(name: string): string | undefined {
      return this.queries?.find((q) => q.name === name)?.sourceName;
   }

   /**
    * Every caller-written join the compiled `runnable` reaches, each resolved
    * to the model-declared sources it reads (see `./caller_joins`).
    * `undefined` when the query does not compile: its own execution fails on
    * that same compile, and {@link assertCallerJoinBasesEarly} is what keeps
    * the compiler's diagnostics from answering first for a gated source.
    * Throws {@link CallerJoinWalkError} for a walk it cannot complete.
    */
   private resolvedCallerJoins(
      runnable: { getPreparedQuery(): Promise<unknown> },
      region: CallerRegion,
   ): Promise<ResolvedCallerJoin[] | undefined> {
      // One walk per request, shared by the routing, boundary and authorize
      // passes, which all read the same live runnable.
      const cached = this.callerJoinResolutions.get(runnable);
      if (cached && cached.region === region) return cached.result;
      const result = this.computeCallerJoins(runnable, region);
      this.callerJoinResolutions.set(runnable, { region, result });
      return result;
   }

   private callerJoinResolutions = new WeakMap<
      object,
      {
         region: CallerRegion;
         result: Promise<ResolvedCallerJoin[] | undefined>;
      }
   >();

   private async computeCallerJoins(
      runnable: { getPreparedQuery(): Promise<unknown> },
      region: CallerRegion,
   ): Promise<ResolvedCallerJoin[] | undefined> {
      let prepared: PreparedQueryIr;
      try {
         prepared = (await runnable.getPreparedQuery()) as PreparedQueryIr;
      } catch {
         return undefined;
      }
      const compiledModelDef = prepared._modelDef;
      if (!compiledModelDef) {
         throw new CallerJoinWalkError("the compiled query carries no model");
      }
      const authorUrls = this.authorUrls();
      const context = {
         // Every source the model declares, on the surface or not: a
         // compiled struct is the model's whatever caller text can name.
         isModelSource: (name: string) =>
            this.allEntryPointGatesBySource.has(name),
         modelSourceNameOf: (sourceID: string, name: string) => {
            for (const entry of Object.values(this.modelDef?.contents ?? {})) {
               if (!isSourceDef(entry) || entry.sourceID !== sourceID) continue;
               // As `computeEntryPointGatesBySource` keys it.
               return (entry as { as?: string }).as ?? entry.name;
            }
            // With no gate to misplace, another file's source of the same
            // name stands in for it.
            return !this.declaresAnyGate() &&
               !this.hasAnyAuthorizeNote() &&
               this.allEntryPointGatesBySource.has(name)
               ? name
               : undefined;
         },
         isCallerVisibleSource: (name: string) =>
            this.entryPointGatesBySource.has(name),
         isModelQuery: (name: string) =>
            (this.modelDef?.contents[name] as { type?: string } | undefined)
               ?.type === "query",
         modelQuerySource: (name: string) => this.modelQuerySource(name),
         authorUrls,
      };
      return collectCallerJoins(prepared, region, authorUrls).map(
         (callerJoin) => ({
            callerJoin,
            compiledModelDef,
            resolution: resolveCallerJoin(
               callerJoin,
               compiledModelDef,
               region,
               context,
            ),
         }),
      );
   }

   private authorUrlsMemo?: ReadonlySet<string>;

   /**
    * The URLs of this model's own files, read off the on-disk `ModelDef` only:
    * a location under any other URL is caller-written.
    */
   private authorUrls(): ReadonlySet<string> {
      if (this.authorUrlsMemo) return this.authorUrlsMemo;
      const urls = new Set<string>();
      const modelDef = this.modelDef;
      if (modelDef) {
         urls.add(modelDef.modelID);
         for (const url of Object.keys(modelDef.modelAnnotations ?? {})) {
            urls.add(url);
         }
         for (const imported of modelDef.imports ?? []) {
            urls.add(imported.importURL);
         }
         const walk = (tree: ModelDef["dependencies"] | undefined) => {
            for (const [url, deps] of Object.entries(tree ?? {})) {
               urls.add(url);
               walk(deps);
            }
         };
         walk(modelDef.dependencies);
         for (const entry of Object.values(modelDef.contents)) {
            const url = (entry as { location?: { url?: string } } | undefined)
               ?.location?.url;
            if (url) urls.add(url);
         }
      }
      this.authorUrlsMemo = urls;
      return urls;
   }

   /**
    * The gates a caller-declared source reached by a caller join carries, read
    * the way a request-declared run target's are: its compiled struct first,
    * and only when that finds none, the text chain as the laundering proof —
    * every base a model source, and any gated one an admitting lock.
    */
   private async decideCallerSource(
      source: CallerSource,
      compiledModelDef: ModelDef,
      alias: string,
      givens: Record<string, GivenValue>,
      graftScope: GraftScope | undefined,
   ): Promise<Awaited<ReturnType<QueryGovernor["resolveGateShape"]>>[]> {
      const gates = this.collectEntryPointGates(
         source.struct as unknown as SourceDef,
         compiledModelDef,
         new Set<SourceDef>(),
         true,
      );
      if (gates.length > 0) {
         // The inherited gate of a source the caller declared has no contents
         // key to graft onto; its on-disk twin does.
         const twins = source.chain.proven
            ? source.chain.terminals.flatMap(
                 (base) => this.entryPointGatesBySource.get(base) ?? [],
              )
            : [];
         const swapped = this.swapForOnDiskTwins(gates, twins);
         return Promise.all(
            swapped.map((entry, i) =>
               entry === gates[i]
                  ? this.resolveGateShape(entry, compiledModelDef, graftScope)
                  : this.resolveGateShape(
                       entry,
                       this.modelDef ?? compiledModelDef,
                       graftScope,
                    ),
            ),
         );
      }
      if (!source.chain.proven) {
         this.denyCallerJoin(alias, "chain_not_established", source.chain.at);
      }
      for (const base of source.chain.terminals) {
         for (const entry of this.entryPointGatesBySource.get(base) ?? []) {
            const shape = this.modelDef
               ? await this.resolveGateShape(entry, this.modelDef, graftScope)
               : ({ shape: "rejected", cause: undefined } as const);
            if (shape.shape === "row_level") {
               this.denyCallerJoin(alias, "row_filter_not_graftable", base);
            }
            denyUnlessAdmitted(shape, givens, alias, "caller_join");
         }
      }
      return [];
   }

   /**
    * Decide every gate a caller-written join reaches, as if the joined source
    * were an extra run target: a lock is decided here and refuses with a 403
    * naming the caller's own alias; a row filter comes back as a graft for
    * that join, attached and proven alongside the run target's. A composite
    * join's row filter is refused, since which member reaches SQL is not known
    * here. A join whose chain cannot be proven, and a walk that cannot be
    * completed, deny. In a model that declares no gate itself, a join that
    * reads a gated source of a file it imports denies, as running it does, and
    * any other join is admitted.
    */
   private async probeCallerJoinGates(
      runnable: QueryMaterializer,
      region: CallerRegion,
      givens: Record<string, GivenValue>,
      graftScope: GraftScope | undefined,
   ): Promise<RowLevelGraftEntry[]> {
      if (!this.declaresAnyGate() && !this.hasAnyAuthorizeNote()) return [];
      let resolved:
         | Awaited<ReturnType<QueryGovernor["resolvedCallerJoins"]>>
         | undefined;
      try {
         resolved = await this.resolvedCallerJoins(runnable, region);
      } catch (err) {
         this.denyCallerJoin(
            (await this.resolveAuthorizeSourceFromRunnable(runnable)) ??
               "query",
            "walk_incomplete",
            errMessage(err),
         );
      }
      if (!resolved) return [];
      if (!this.declaresAnyGate()) {
         for (const { callerJoin, compiledModelDef } of resolved) {
            const joined = callerJoin.join as unknown as SourceDef;
            if (carriesGateNote([joined], compiledModelDef)) {
               this.denyCallerJoin(
                  callerJoin.alias,
                  "gate_in_imported_file",
                  callerJoin.alias,
               );
            }
         }
         return [];
      }
      const grafts: RowLevelGraftEntry[] = [];
      for (const { callerJoin, compiledModelDef, resolution } of resolved) {
         const alias = callerJoin.alias;
         if (resolution.kind === "unproven") {
            this.denyCallerJoin(alias, "chain_not_established", resolution.at);
         }
         const shapes: {
            at: string;
            shape: Awaited<ReturnType<QueryGovernor["resolveGateShape"]>>;
         }[] = [];
         // The names come from the compiled join, so they are the model's own
         // sources whether or not caller text can name them: a composite's
         // members and a named query's base may be off the surface.
         for (const name of resolution.names) {
            for (const entry of this.allEntryPointGatesBySource.get(name) ??
               []) {
               shapes.push({
                  at: name,
                  shape: this.modelDef
                     ? await this.resolveGateShape(
                          entry,
                          this.modelDef,
                          graftScope,
                       )
                     : ({ shape: "rejected", cause: undefined } as const),
               });
            }
         }
         for (const source of resolution.callerSources) {
            for (const shape of await this.decideCallerSource(
               source,
               compiledModelDef,
               alias,
               givens,
               graftScope,
            )) {
               shapes.push({ at: source.key, shape });
            }
         }
         for (const { at, shape } of shapes) {
            if (shape.shape === "row_level") {
               if (resolution.composite) {
                  this.denyCallerJoin(alias, "row_filter_not_graftable", at);
               }
               grafts.push({
                  label: alias,
                  graftTarget: shape.graftTarget,
                  ...(shape.landing !== undefined
                     ? { landing: shape.landing }
                     : {}),
                  filterText: shape.filterText,
                  condition: shape.condition,
                  givenNames: shape.givenNames,
                  callerJoinPath: callerJoin.path,
               });
               continue;
            }
            denyUnlessAdmitted(shape, givens, alias, "caller_join");
         }
      }
      return grafts;
   }

   /** The one refusal for a caller join, naming only the caller's own alias. */
   private denyCallerJoin(alias: string, reason: string, at: string): never {
      recordRowLevelGateDecision("denied_by_gate", "caller_join");
      logger.debug("Caller join is not provably allowed; denying", {
         modelPath: this.modelPath,
         alias,
         reason,
         at,
      });
      throw AccessDeniedError.forSource(alias);
   }

   /**
    * The query boundary (the *what* axis, 404) for caller-written joins: a
    * join may reach only what `run:` could. A join to an exported author query
    * passes on that query's name; any other passes only when every source it
    * reaches is curated (a composite on its own name, as a composite run
    * target is), and one whose chain cannot be proven, or that the walk cannot
    * complete, is refused. Runs before any authorize gate and under
    * `bypassAuthorize`, like the run target's own backstop. A no-op when the
    * boundary is inert.
    */
   private async assertCallerJoinsQueryable(
      runnable: QueryMaterializer,
      region: CallerRegion,
   ): Promise<void> {
      const { mode, exploresDeclared } = this.queryBoundary;
      if (mode === "all" || !exploresDeclared) return;
      const refusal = () =>
         this.notQueryable("Query target is not queryable.", true, "source");
      let resolved: Awaited<ReturnType<QueryGovernor["resolvedCallerJoins"]>>;
      try {
         resolved = await this.resolvedCallerJoins(runnable, region);
      } catch {
         throw refusal();
      }
      if (!resolved) throw refusal();
      for (const { resolution } of resolved) {
         if (resolution.kind === "unproven") throw refusal();
         if (resolution.boundaryUnprovenAt !== undefined) throw refusal();
         if (
            resolution.curatedQuery &&
            this.isCuratedQuery(resolution.curatedQuery)
         ) {
            continue;
         }
         for (const name of resolution.boundaryNames) {
            if (!this.isCuratedSource(name)) throw refusal();
         }
      }
   }

   /**
    * The query boundary for the joins a document's own text writes, on its
    * compiled `runnable`, as the query route checks a caller join. Before it
    * compiles there is nothing to check: the text compiles against the
    * published surface, where a name off it names nothing (surface_view.ts).
    * A no-op when the boundary is inert.
    */
   public async assertDocumentJoinsQueryable(
      text: string,
      runnable?: { getPreparedQuery(): Promise<unknown> },
   ): Promise<void> {
      if (!runnable) return;
      await this.assertCallerJoinsQueryable(runnable as QueryMaterializer, {
         kind: "query",
         text,
      });
   }

   /**
    * The boundary's refusal for a gated name reached through an alias or a join,
    * which the caller did not write. In a gated model its words are the generic
    * sentence, since `No queryable source "<name>".` beside `Query target is not
    * queryable.` would confirm the name is a real, locked source.
    */
   private refuseGatedNameAsBoundary(name: string): void {
      try {
         this.assertQueryBoundaryEarly(name, undefined, undefined);
      } catch (error) {
         if (
            error instanceof NotQueryableError &&
            !(error instanceof OffSurfaceError) &&
            this.hasAnyAuthorizeNote()
         ) {
            throw new NotQueryableError(GENERIC_NOT_QUERYABLE);
         }
         throw error;
      }
   }

   /**
    * Throws the generic 404 for `query` (with the document's `definitions`
    * ahead of it) when a run target, or the base chain of a source the text
    * declares, is not queryable, in a model where that 404 is the only answer:
    * a hidden source, a hidden gated one and an absent one then read the same,
    * so neither a compile problem nor a document that comes back confirms a
    * name. An ungated model explains a hidden source already, so there the
    * compile problem is shown. A no-op when the boundary is inert.
    */
   public assertTextNameVisible(query: string, definitions: string): void {
      const { mode, exploresDeclared } = this.queryBoundary;
      if (mode === "all" || !exploresDeclared) return;
      if (!this.hasAnyAuthorizeNote()) return;
      const text = `${definitions}\n${query}`;
      const queryable = (name: string): boolean =>
         this.isCuratedSource(name) || this.derivesFromCurated(name, text);
      if (
         extractRunTargetSourceNames(text).every(queryable) &&
         [...buildDerivationBaseMap(text).keys()].every(queryable)
      ) {
         return;
      }
      throw new NotQueryableError(GENERIC_NOT_QUERYABLE);
   }

   /**
    * Decide, before compiling, every lock a caller-written join's TEXT
    * reaches, so a refused caller hears 403 rather than the compiler's opinion
    * of a column on that source. Never the authority: the compiled checks
    * decide, a chain this cannot follow just stops, and a join in a
    * declaration the query never runs is read too — an over-denial, never an
    * admission. A name off the published surface is not one caller text can
    * reach, and is not decided.
    */
   private async assertCallerJoinBasesEarly(
      query: string,
      givens: Record<string, GivenValue>,
      /** Locked names this request already decided; each one decided here is added. */
      decided: Set<string> = new Set(),
   ): Promise<void> {
      const joins = buildJoinBaseMap(query);
      if (joins.size === 0) return;
      if (!this.declaresAnyGate() || !this.modelDef) return;
      const derivations = buildDerivationBaseMap(query);
      for (const [alias, bases] of joins) {
         const seen = new Set<string>();
         // Each name with how it was reached: written in the text, or as the
         // source a model query reads, which is the model's own whatever
         // caller text can name.
         const worklist = [...bases].map((name) => ({ name, model: false }));
         for (let i = 0; i < worklist.length; i++) {
            const { name, model } = worklist[i];
            if (seen.has(name)) continue;
            seen.add(name);
            if (seen.size > REQUEST_CHAIN_MAX_NAMES) break;
            if (!model && this.offSurface(name)) continue;
            const gatesBySource = model
               ? this.allEntryPointGatesBySource
               : this.entryPointGatesBySource;
            if (!gatesBySource.has(name)) {
               if (!model) {
                  for (const base of derivations.get(name) ?? []) {
                     worklist.push({ name: base, model: false });
                  }
               }
               // A named-query hop is this join's to decide, under its alias.
               const querySource = this.queries?.find(
                  (q) => q.name === name,
               )?.sourceName;
               if (querySource)
                  worklist.push({ name: querySource, model: true });
               continue;
            }
            if (decided.has(name)) continue;
            for (const entry of gatesBySource.get(name) ?? []) {
               const resolution = await this.resolveGateShape(
                  entry,
                  this.modelDef,
                  this.defaultGraftScope(),
               );
               if (resolution.shape === "row_level") continue;
               denyUnlessAdmitted(resolution, givens, alias, "caller_join");
            }
            decided.add(name);
         }
      }
   }

   /**
    * Whether `name` is a source or query this model declares that is off the
    * surface caller text compiles against in this request
    * (surface_view.ts): caller text cannot reach it by name.
    */
   private offSurface(name: string): boolean {
      const rule = currentSurfaceRule();
      if (!rule || !this.modelDef) return false;
      if (!Object.hasOwn(this.modelDef.contents, name)) return false;
      return !rule(name);
   }

   /**
    * Authorize a compiled runnable and return THE RUNNABLE TO EXECUTE — the
    * one authoritative gate entry point. A row-level gate has no admit/deny
    * answer, only a set of rows, so it is enforced by recompiling the caller's
    * UNMODIFIED query against a model whose entry source carries the condition
    * as a `where:`. Appending `+ {where: ...}` to the query text would leak: it
    * binds to the caller's last stage and a projection can neutralize it.
    *
    * Locks and rejected gates are decided by {@link probeEntryPointGates};
    * row-level gates are collected and grafted together. With none,
    * `runnable` is returned unchanged.
    *
    * A row-level gate with no `options.recompile` denies (nothing to rewrite),
    * except for a `checkOnly` caller whose gate is decidable (see below).
    *
    * Otherwise all conditions graft onto ONE copied `ModelDef`
    * ({@link getOrBuildGraftedMaterializer}), `recompile` produces the runnable,
    * and {@link assertGateLanded} proves each condition is present before it is
    * trusted. Any failure denies; the 403 names nothing about the gate (a gate
    * reading `childtable.name` reveals a relationship), details go to `debug`.
    */
   private async authorizeAndBindRunnable(
      runnable: QueryMaterializer,
      givens: Record<string, GivenValue>,
      options?: {
         recompile?: (
            materializer: ModelMaterializer,
            grafts: ReadonlyArray<{
               graftTarget: string;
               landing?: DerivationLanding;
               condition: FilterCondition;
            }>,
         ) => QueryMaterializer;
         bypassAuthorize?: boolean;
         /** The scope a row-level gate grafts against; defaults to
          *  {@link defaultGraftScope}. */
         graftScope?: GraftScope;
         /**
          * The runnable is a routed variant (a served copy, a persisted view
          * or a rollup) answering past its entry point's gate. A variant keeps
          * the author's gates on its own output, where its plan proved them
          * exact, so every row filter is grafted there, at the run target,
          * even where the variant's text reaches it through a derivation.
          * `govern` refuses a variant whose live entry point inherits a row
          * filter through `->`.
          */
         routedVariant?: boolean;
         /** See {@link assertAuthorizedFromCompiledRunnable}. */
         skipOwnSourceGate?: boolean;
         /**
          * The caller's appended text at `/compile` append scope; see {@link foldRequestDeclaredTwins}.
          * Kept apart from `callerQueryText`, whose presence arms the launder check.
          */
         compileCallerText?: string;
         /**
          * The CALLER-written query text, read by
          * {@link assertRequestDeclaredEntryPointIsNotLaundered} and
          * {@link foldRequestDeclaredTwins}. Absent for text the author wrote,
          * which keeps the author-side fail-open.
          */
         callerQueryText?: string;
         /**
          * The caller will NEVER execute this runnable (`/compile`). Only such
          * a caller may get back an ungrafted runnable when a gate resolved.
          */
         checkOnly?: boolean;
         /**
          * Where caller-written text sits, and the LIVE compiled query to find
          * its joins in — never a storage serve shape or pre-aggregation
          * runnable, which re-emit author joins with no annotations. Absent
          * for text the author wrote, such as a named query or a whole-file
          * `/compile`. See {@link probeCallerJoinGates}.
          */
         callerJoins?: { runnable: QueryMaterializer; region: CallerRegion };
         /**
          * This request's bypass was already noted by an earlier bind (the
          * degrade-to-live retry re-binds the live runnable): skip the second
          * audit line and counter tick, nothing else.
          */
         bypassAlreadyNoted?: boolean;
      },
   ): Promise<CallerRunnable> {
      // Bypass skips the gate walk but not the source-name resolution (the
      // audit trail) or the inherited-filter bind check: a misbound `where:` is
      // a wrong answer, not an authorization decision.
      if (options?.bypassAuthorize) {
         if (!options.bypassAlreadyNoted) {
            this.noteAuthorizeBypass(
               "runnable",
               await this.resolveAuthorizeSourceFromRunnable(runnable),
            );
         }
         await this.assertNoMisboundInheritedFilters(
            runnable,
            new Set(),
            "entry_point",
            options?.callerJoins?.region,
         );
         // Nothing was evaluated; the record names the gates the walk found
         // in force and skipped.
         const inForce = await this.entryPointGatesInForce(runnable);
         if (inForce) {
            this.enforcedGatesByRunnable.set(
               runnable,
               enforcedGatesOf(inForce),
            );
         }
         // The explicit bypass: governed by decision, nothing evaluated.
         return mintCallerRunnable(runnable);
      }

      const graftScope = options?.graftScope ?? this.defaultGraftScope();
      const evaluated: GateEntry[] = [];
      const entryPointRowLevel = await this.probeEntryPointGates(
         runnable,
         givens,
         graftScope,
         {
            skipOwnSourceGate: options?.skipOwnSourceGate,
            callerText: options?.compileCallerText ?? options?.callerQueryText,
            atRunTarget: options?.routedVariant,
         },
         evaluated,
      );
      // Every non-bypass exit: the runnable governance decided, branded.
      const bound = (result: QueryMaterializer): CallerRunnable => {
         this.enforcedGatesByRunnable.set(result, enforcedGatesOf(evaluated));
         return mintCallerRunnable(result);
      };

      // Keyed on the RUN TARGET's own gates, never on the caller-join grafts
      // added below: a harmless caller join into any row-gated source must not
      // skip this check for a laundered run target.
      if (entryPointRowLevel.length === 0) {
         // No gate collected does not mean ungated when the request declared
         // the entry point itself. Skipped under `skipOwnSourceGate`, where
         // `entryPointGatesBySource` is the wrong file's namespace.
         if (options?.callerQueryText && !options?.skipOwnSourceGate) {
            await this.assertRequestDeclaredEntryPointIsNotLaundered(
               runnable,
               options.callerQueryText,
               givens,
               graftScope,
               evaluated,
            );
         }
      }

      const callerJoinRowLevel = options?.callerJoins
         ? await this.probeCallerJoinGates(
              options.callerJoins.runnable,
              options.callerJoins.region,
              givens,
              graftScope,
           )
         : [];
      // A graft can only be proven on the runnable the walk read; a routed
      // serve shape is a different compile.
      if (
         callerJoinRowLevel.length > 0 &&
         options?.callerJoins?.runnable !== runnable
      ) {
         this.denyCallerJoin(
            callerJoinRowLevel[0].label,
            "routed_past_caller_join_gate",
            callerJoinRowLevel[0].graftTarget,
         );
      }
      const rowLevel = [...entryPointRowLevel, ...callerJoinRowLevel];
      const siteOf = (graft: RowLevelGraftEntry): AuthorizeGateSite =>
         graft.callerJoinPath ? "caller_join" : "entry_point";
      // Before any exit, `checkOnly` included: `/compile` must refuse what the
      // query route refuses. A grafted runnable is checked again below.
      await this.assertNoMisboundInheritedFilters(
         runnable,
         new Set(),
         rowLevel.length > 0 ? siteOf(rowLevel[0]) : undefined,
         options?.callerJoins?.region,
      );
      if (rowLevel.length === 0) return bound(runnable);

      if (!options?.recompile) {
         // Without `recompile` the filter cannot attach, so a caller that will
         // RUN this must be denied. A `checkOnly` caller runs nothing, and the
         // query path answers a gated source with filtered rows, not a 403, so
         // denying `/compile` would only make gated sources un-authorable.
         // Admitted only when the gate is decidable without running: it reads
         // no given, or the caller supplied every given it reads. Missing
         // givens still deny, so an anonymous caller learns nothing.
         const decidable = (g: (typeof rowLevel)[number]) =>
            g.givenNames.length === 0 ||
            g.givenNames.every((name) => Object.hasOwn(givens, name));
         if (!options?.checkOnly || !rowLevel.every(decidable)) {
            recordRowLevelGateDecision("denied_by_gate", siteOf(rowLevel[0]));
            throw AccessDeniedError.forSource(rowLevel[0].label);
         }
         return bound(runnable);
      }

      // `graftScope` is defined here: `row_level` requires one.
      const recompiled = await this.graftAndProve(
         rowLevel,
         graftScope!,
         givens,
         options.recompile,
         options.callerJoins?.region,
      );
      return bound(recompiled);
   }

   /**
    * Graft `rowLevel`'s gates onto the run target, recompile, and prove
    * every grafted condition landed and reads the field it was written
    * against (and every other inherited filter too): the recompiled runnable,
    * or the denial. A gate the model's own text rebinds is denied as such
    * ({@link modelRebindDenial}); any other failure as the gate's.
    */
   private async graftAndProve(
      rowLevel: RowLevelGraftEntry[],
      graftScope: GraftScope,
      givens: Record<string, GivenValue>,
      recompile: (
         materializer: ModelMaterializer,
         grafts: ReadonlyArray<{
            graftTarget: string;
            landing?: DerivationLanding;
            condition: FilterCondition;
         }>,
      ) => QueryMaterializer,
      region: CallerRegion | undefined,
   ): Promise<QueryMaterializer> {
      const siteOf = (graft: RowLevelGraftEntry): AuthorizeGateSite =>
         graft.callerJoinPath ? "caller_join" : "entry_point";
      try {
         // Deduped for the graft only; every site is still proven below.
         const grafts = Array.from(
            new Map(
               rowLevel.map((g) => [
                  `${g.graftTarget}\u0000${JSON.stringify(g.landing ?? null)}\u0000${g.filterText}`,
                  g,
               ]),
            ).values(),
         );
         // Caller text compiles against the surface here too.
         const graftedMaterializer = await surfaceOf(
            this.getOrBuildGraftedMaterializer(grafts, graftScope),
         );
         await this.ensureSharedQueryModel(graftedMaterializer);
         const recompiled = recompile(graftedMaterializer, grafts);
         await this.assertGateLanded(recompiled, rowLevel);
         // `assertGateLanded` proves only that the condition is present; a
         // `rename:`/`except:` misbind still satisfies that, because Malloy
         // resolves field references late. This proves it reads the field it
         // was written against (`./filter_binding_guard`), for caller-join
         // grafts too (located by `callerJoinPath`).
         await this.assertGraftedGatesBind(recompiled, rowLevel, graftScope);
         // Covers the other misbindable shapes: a plain author `where:` and a
         // joined source's own filter. Grafted conditions (run target and
         // caller joins) are excluded as `alreadyProven`: this walk's
         // location-based classification cannot place their synthetic
         // compile location.
         await this.assertNoMisboundInheritedFilters(
            recompiled,
            new Set(rowLevel.map((r) => r.condition)),
            siteOf(rowLevel[0]),
            region,
         );
         this.rowLevelFilteredRunnables.set(recompiled, rowLevel);
         return recompiled;
      } catch (err) {
         // The inherited-filter guard on the recompile already booked and
         // logged its own denial, and says so to the caller: kept as it is.
         if (
            err instanceof AccessDeniedError &&
            err.inheritedFilter !== undefined
         ) {
            throw err;
         }
         recordRowLevelGateDecision("denied_by_gate", siteOf(rowLevel[0]));
         const rebound = this.modelRebindDenial(err, rowLevel, givens, region);
         if (rebound) throw rebound;
         // Denies every query of this gate until it attaches: an operator
         // must see it at the default level.
         logger.warn("Row-level authorize attach failed; denying", {
            modelPath: this.modelPath,
            error: errMessage(err),
         });
         // A caller missing a given a gate reads gets the plain denial, as
         // on any other query of the source.
         if (
            err instanceof GateFieldDroppedByOutput &&
            suppliedEveryGiven(rowLevel, givens)
         ) {
            throw AccessDeniedError.derivedOutput(
               rowLevel[0].label,
               err.declared,
            );
         }
         throw AccessDeniedError.forSource(rowLevel[0].label);
      }
   }

   /**
    * Resolve the run-target `SourceDef`/`ModelDef`, the composite member it
    * resolved to, and two signals `./filter_binding_guard` uses to identify a
    * condition parsed from THIS request's own text:
    *
    * - `compiledUrl`: the synthetic `internal://` URL of the request's text,
    *   which locates the caller-written span. `undefined` for a named run,
    *   whose URL is the model file's — a misbind baked into a declared query
    *   must not be taken for caller text by sharing it.
    * - `queryLocation`: `prepared._query.location`. Needed because `query: q2
    *   is X extend { where: … }` can leave the struct carrying X's location,
    *   so q2's own filter sits outside the struct's span.
    *
    * `undefined`s mean "no further gate to check", not deny; the own-source
    * gate stays the authoritative deny for an unresolvable target.
    */
   private async resolveRunTargetStruct(runnable: {
      getPreparedQuery(): Promise<unknown>;
   }): Promise<{
      struct: SourceDef | undefined;
      modelDef: ModelDef | undefined;
      compositeResolvedSourceDef: SourceDef | undefined;
      compiledUrl: string | undefined;
      queryLocation: DocumentLocationLike | undefined;
      pipeline: readonly StageLike[] | undefined;
   }> {
      try {
         const view = await readPreparedQuery(runnable);
         const modelDef = view.modelDef
            ? withHiddenSourcesBack(view.modelDef as ModelDef, () =>
                 this.hiddenSourcesIndex(),
              )
            : this.modelDef;
         if (!modelDef)
            return {
               struct: undefined,
               modelDef: undefined,
               compositeResolvedSourceDef: undefined,
               compiledUrl: undefined,
               queryLocation: undefined,
               pipeline: undefined,
            };
         const location = view.location as DocumentLocationLike | undefined;
         return {
            struct: resolveStructRef(view.structRef, modelDef),
            modelDef,
            compositeResolvedSourceDef: view.compositeResolvedSourceDef as
               | SourceDef
               | undefined,
            compiledUrl:
               typeof location?.url === "string" &&
               location.url.startsWith("internal://")
                  ? location.url
                  : undefined,
            queryLocation: location,
            pipeline: view.pipeline as readonly StageLike[] | undefined,
         };
      } catch {
         // Not fail-open: if getPreparedQuery() throws here, execution's own
         // getPreparedResult()/run() (same compilation) throws too, so no data
         // is returned. Safety depends on execution sharing this compilation.
         return {
            struct: undefined,
            modelDef: undefined,
            compositeResolvedSourceDef: undefined,
            compiledUrl: undefined,
            queryLocation: undefined,
            pipeline: undefined,
         };
      }
   }

   /** See `./gate_classification`'s {@link collectEntryPointGates}. */
   private collectEntryPointGates(
      struct: SourceDef | undefined,
      modelDef: ModelDef | undefined,
      seen: Set<SourceDef> = new Set(),
      treatAsOwnGate = false,
      entryPointStruct: SourceDef | undefined = struct,
      excludeNotes: readonly AnnotationNote[] = [],
   ): GateEntry[] {
      return collectEntryPointGatesImpl(
         struct,
         modelDef,
         seen,
         treatAsOwnGate,
         entryPointStruct,
         excludeNotes,
      );
   }

   /**
    * This model's {@link GateClassificationDeps} (see
    * {@link gateClassificationDepsCache}).
    */
   private gateClassificationDeps(): GateClassificationDeps {
      this.gateClassificationDepsCache ??= createGateClassificationDeps(
         this.givens ?? [],
         this.modelPath,
      );
      return this.gateClassificationDepsCache;
   }

   /** See `./gate_classification`'s {@link resolveGateShape}. */
   private async resolveGateShape(
      entry: GateEntry,
      originModelDef: ModelDef,
      graftScope: GraftScope | undefined,
   ): Promise<
      | {
           shape: "row_level";
           graftTarget: string;
           landing?: DerivationLanding;
           filterText: string;
           condition: FilterCondition;
           givenNames: readonly string[];
        }
      | {
           shape: "lock";
           condition: FilterCondition;
           givenNames: readonly string[];
           givenNamesById: ReadonlyMap<string, string>;
        }
      | { shape: "rejected"; cause?: RowLevelGateRejectionCause }
   > {
      const result = await resolveGateShapeImpl(
         entry,
         originModelDef,
         graftScope,
         this.gateClassificationDeps(),
      );
      // Widen {@link authorizeReferencedGivenNames} with the gate's resolved
      // names: a column the gate compares can read another given through a
      // dimension (`scoped = $ORG` over `scoped is org_id + $OFFSET`), which
      // the text scan at construction cannot see. Without this, omitting it
      // answers Malloy's error naming it rather than the opaque 403. Every
      // resolved name is on the model's given surface (classification
      // rejects a gate with one off it), so the off-surface set is unchanged.
      if (result.shape !== "rejected") {
         for (const name of result.givenNames) {
            this.authorizeReferencedGivenNames.add(name);
         }
      }
      return result;
   }

   /**
    * Build (or reuse, see {@link graftedMaterializerCache}) the
    * `ModelMaterializer` every row-level gate on this run target grafts onto.
    */
   private getOrBuildGraftedMaterializer(
      grafts: ReadonlyArray<{
         graftTarget: string;
         landing?: DerivationLanding;
         filterText: string;
         condition: FilterCondition;
      }>,
      graftScope: GraftScope,
   ): ModelMaterializer {
      // Distinct separators (U+0000 within a pair, U+0001 between pairs) so
      // two different graft sets can never produce the same key and share a
      // materializer.
      const key =
         `${graftScope.cacheScope}\u0000` +
         grafts
            .map(
               (g) =>
                  `${g.graftTarget}\u0000${JSON.stringify(g.landing ?? null)}\u0000${g.filterText}`,
            )
            .sort()
            .join("\u0001");
      const materializer = this.graftedMaterializerCache.get(key);
      if (materializer) {
         // Re-insert so eviction is LRU, not FIFO (which would evict the hot
         // model-wide scope).
         this.graftedMaterializerCache.delete(key);
         this.graftedMaterializerCache.set(key, materializer);
         return materializer;
      }
      const built = this.buildGraftedMaterializer(grafts, graftScope);
      this.graftedMaterializerCache.set(key, built);
      // Evict after inserting, so the entry just built is never dropped.
      while (
         this.graftedMaterializerCache.size >
         QueryGovernor.GRAFTED_MATERIALIZER_CACHE_MAX
      ) {
         const oldest = this.graftedMaterializerCache.keys().next();
         if (oldest.done) break;
         this.graftedMaterializerCache.delete(oldest.value);
      }
      return built;
   }

   /**
    * Deep-copy `modelDef`, append each grafted condition to its target's
    * `filterList`, and reload the copy through the scope's own runtime
    * ({@link GraftScope.runtime}).
    *
    * `modelDef` itself is NEVER mutated (concurrent requests with other gate
    * sets keep compiling against it).
    *
    * Safe ONLY because it is scoped to the gates THIS request reaches (entry
    * point and caller joins). An AUTHOR join inside another source keeps its
    * own `filterList` array from model load, so it stays unfiltered (one author
    * path, a join through a named query over an imported source, is filtered —
    * the safe direction). Do not graft every gated source up front: that fires
    * gates on author joins that must not fire.
    */
   private buildGraftedMaterializer(
      grafts: ReadonlyArray<{
         graftTarget: string;
         landing?: DerivationLanding;
         condition: FilterCondition;
      }>,
      { modelDef, runtime }: GraftScope,
   ): ModelMaterializer {
      if (!runtime) {
         throw new Error(
            "no retained runtime to graft a row-level gate through",
         );
      }
      const copy = structuredClone(modelDef);
      for (const { graftTarget, landing, condition } of grafts) {
         const target = copy.contents[graftTarget];
         if (!target || !isSourceDef(target)) {
            throw new Error(
               `graft target "${graftTarget}" is not a source in this model`,
            );
         }
         // A gate read on a derivation's base filters that base's copy inside
         // the derivation, so the derivation groups, ranks and limits only the
         // rows the gate admits.
         const site =
            landing === undefined
               ? target
               : derivationLevel(target, landing, copy.contents);
         if (!site) {
            throw new Error(
               `graft target "${graftTarget}" does not derive from the gated base`,
            );
         }
         // Spread-assign a NEW array; never `push`. Malloy shares `filterList`
         // arrays across its spread copies and `structuredClone` preserves
         // that aliasing, so pushing would land the gate on author join copies.
         site.filterList = [...(site.filterList ?? []), condition];
         this.graftIntoNamedQuerySnapshots(
            copy,
            graftTarget,
            target,
            landing,
            condition,
         );
      }
      return runtime._loadModelFromModelDef(copy);
   }

   /**
    * Append `condition` to any NAMED QUERY in `copy` whose stored run target
    * is a pre-graft snapshot of `target`.
    *
    * A model-level `query: tile is gated -> {…}` over an IMPORTED `gated`
    * stores an inlined copy of the struct as its `structRef`, which Malloy
    * reuses verbatim; grafting `contents[graftTarget]` alone never reaches it,
    * and the prover would then deny an authorized caller. This is the
    * single-query dashboard shape (`docs/dashboards.md`).
    *
    * Each limit is load-bearing:
    *  - match `sourceID` ONLY, never `referenceID`: join copies carry the
    *    base's `referenceID`, so matching it would leak the gate onto joins.
    *    The one exception is a snapshot with no `sourceID` at all, an inline
    *    `gated extend { … }`, matched by {@link resolveGraftTargetImpl}, the same
    *    resolution the request path used to choose `graftTarget`;
    *  - APPEND to the snapshot; never repoint `structRef` at the name, which
    *    would drop the reference's `sourceArguments`;
    *  - NO recursion into `fields` (joins), the `pipeline`, or a composite's
    *    `sources[]` (composite member snapshots fail closed).
    *
    * Idempotent by `condition.code`. For a gated `query_source` the filter
    * applies inside the stored query's run target, so its aggregates are
    * caller-rows, not all-rows.
    */
   private graftIntoNamedQuerySnapshots(
      copy: ModelDef,
      graftTarget: string,
      target: SourceDef,
      landing: DerivationLanding | undefined,
      condition: FilterCondition,
   ): void {
      const sourceID = target.sourceID;
      // No `sourceID` means no safe way to tell this struct from another of
      // the same name in an inheritance chain — skip rather than guess.
      if (!sourceID) return;
      for (const [key, value] of Object.entries(copy.contents)) {
         if (key === graftTarget) continue;
         const named = value as unknown as {
            type?: string;
            structRef?: unknown;
         };
         if (named?.type !== "query") continue;
         const snapshot = named.structRef;
         if (!snapshot || typeof snapshot !== "object") continue;
         const struct = snapshot as SourceDef;
         // An inline extension (`query: q is gated extend { … } -> v`) stores
         // a new struct with NO `sourceID` of its own, so the identity match
         // above never reaches it. Match it the way the request path chose
         // this graft target for that same struct (`resolveGraftTarget`),
         // so the two decisions cannot disagree. The bind guards that run
         // after the graft still prove the condition reads `graftTarget`'s
         // own column on this struct.
         // The gated base's copy inside the snapshot when the gate was read
         // on a derivation's base; none leaves it ungrafted, and the prover
         // then denies.
         const siteIn = (snapshot: SourceDef) =>
            landing === undefined
               ? snapshot
               : derivationLevel(snapshot, landing, copy.contents);
         if (struct.sourceID === undefined) {
            if (resolveGraftTargetImpl(struct, copy, copy) !== graftTarget)
               continue;
            const site = siteIn(struct);
            // Identity, not `code`: a `where:` the query's author wrote with
            // the same text must not stand in for the gate's own condition.
            if (!site || site.filterList?.includes(condition)) continue;
            site.filterList = [...(site.filterList ?? []), condition];
            continue;
         }
         if (struct.sourceID !== sourceID) continue;
         const site = siteIn(struct);
         if (!site || site.filterList?.some((f) => f.code === condition.code))
            continue;
         // Spread-assign, never `push` — same aliasing reason as the graft
         // site above.
         site.filterList = [...(site.filterList ?? []), condition];
      }
   }

   /**
    * The grafted-gate half of the filter-binding guard (see
    * `./filter_binding_guard`). Each entry's `graftTarget` names its declaring
    * struct in `graftScope.modelDef.contents`; the struct it must bind against
    * is the executed run target, or for a `callerJoinPath` entry the join
    * re-located on THIS recompile by `locateCallerJoin`.
    */
   private async assertGraftedGatesBind(
      recompiled: QueryMaterializer,
      rowLevel: ReadonlyArray<{
         graftTarget: string;
         landing?: DerivationLanding;
         condition: FilterCondition;
         label: string;
         callerJoinPath?: CallerJoinPath;
      }>,
      graftScope: GraftScope,
   ): Promise<void> {
      // Resolved lazily: a caller-join-only `rowLevel` never reads it.
      let executedStruct: SourceDef | undefined;
      let executedModelDef: ModelDef | undefined;
      let preparedForCallerJoins: PreparedQueryIr | undefined;
      for (const {
         graftTarget,
         landing,
         condition,
         callerJoinPath,
         label,
      } of rowLevel) {
         const graftTargetStruct = graftScope.modelDef.contents[graftTarget];
         // The declaring side of a gate read on a derivation's base is that
         // base's copy inside the graft target as the model compiled it: the
         // condition was lifted in the base's field space.
         const entryPointStruct =
            landing === undefined || !isSourceDef(graftTargetStruct)
               ? graftTargetStruct
               : derivationLevel(
                    graftTargetStruct,
                    landing,
                    graftScope.modelDef.contents,
                 );
         let site: SourceDef | undefined;
         if (callerJoinPath) {
            preparedForCallerJoins ??=
               (await recompiled.getPreparedQuery()) as PreparedQueryIr;
            const located = locateCallerJoin(
               preparedForCallerJoins,
               callerJoinPath,
            ) as SourceDef | undefined;
            // A query-source join's own struct is its output columns; bind against the inner base the graft landed on.
            site =
               located && condition.code
                  ? landing === undefined
                     ? this.resolveFilterListLandingStruct(
                          located,
                          graftScope.modelDef,
                          condition.code,
                          0,
                       )
                     : derivationLevel(
                          located,
                          landing,
                          preparedQueryView(preparedForCallerJoins).modelDef
                             ?.contents,
                       )
                  : undefined;
            if (!site) {
               throw new Error(
                  "a caller join's row-security gate could not be re-located on the recompiled query",
               );
            }
         } else {
            if (executedStruct === undefined) {
               const { struct, compositeResolvedSourceDef, modelDef } =
                  await this.resolveRunTargetStruct(recompiled);
               executedStruct = compositeResolvedSourceDef ?? struct;
               executedModelDef = modelDef;
               // Unlike `assertNoMisboundInheritedFilters`, this IS the
               // authoritative proof for a grafted gate, so unresolvable
               // must deny rather than skip.
               if (!executedStruct) {
                  throw new Error(
                     "a row-security gate's executed source could not be resolved",
                  );
               }
            }
            if (landing === undefined) {
               site = executedStruct;
            } else {
               // The base's copy the graft landed on, inside the run target.
               site = derivationLevel(
                  executedStruct,
                  landing,
                  executedModelDef?.contents,
               );
               if (
                  !site ||
                  !condition.code ||
                  !site.filterList?.some((f) => f.code === condition.code)
               ) {
                  throw new Error(
                     "a row-security gate did not land on its derivation base",
                  );
               }
            }
         }
         const entryPoint =
            entryPointStruct && isSourceDef(entryPointStruct)
               ? entryPointStruct
               : undefined;
         try {
            assertGraftedGateBindsToDeclaringSource(
               entryPoint,
               site,
               condition,
               graftScope.modelDef,
               this.siblingModelDefResolver,
            );
         } catch (err) {
            // A gate the model's own text already rebinds (its compile of the
            // graft target fails the same proof, so no caller text did it)
            // is a problem in the model, said as one; any other failure stays
            // the gate's denial.
            // `entryPoint` is the graft target (or the base copy the graft
            // landed on) as the model compiled it.
            const refusal =
               entryPoint &&
               graftedGateRebindByModel(
                  entryPoint,
                  entryPoint,
                  condition,
                  graftScope.modelDef,
                  this.siblingModelDefResolver,
               );
            if (refusal) throw new ReboundGraft(refusal, label);
            // Refused all the same; only the message differs. It names
            // `site`, so only one the request's own text declares.
            const declared = (site as { as?: string }).as;
            if (
               declared !== undefined &&
               site.location?.url.startsWith("internal://") &&
               landing === undefined &&
               this.gateBindsOnInput(
                  entryPoint,
                  site,
                  condition,
                  graftScope.modelDef,
                  executedModelDef,
               )
            ) {
               throw new GateFieldDroppedByOutput(errMessage(err), declared);
            }
            throw err;
         }
      }
   }

   /**
    * Whether `condition`, which does not bind on `site`'s own output, binds
    * on the source `site` derives from, where the graft landed.
    */
   private gateBindsOnInput(
      entryPoint: SourceDef | undefined,
      site: SourceDef,
      condition: FilterCondition,
      graftModelDef: ModelDef,
      executedModelDef: ModelDef | undefined,
   ): boolean {
      const input = condition.code
         ? this.resolveFilterListLandingStruct(
              site,
              executedModelDef,
              condition.code,
              0,
           )
         : undefined;
      if (!input || input === site) return false;
      try {
         assertGraftedGateBindsToDeclaringSource(
            entryPoint,
            input,
            condition,
            graftModelDef,
            this.siblingModelDefResolver,
         );
         return true;
      } catch {
         return false;
      }
   }

   /**
    * Fail-closed guard against a `rename:`/`except:`/`accept:` derivation
    * freeing up a name a filter still reads by TEXT, silently rebinding it to
    * a different column. Hands the run-target struct to
    * {@link assertInheritedSourceFiltersBind}, which walks every inherited
    * `filterList` entry and every reachable joined source.
    *
    * An unresolvable struct no-ops: every caller has its own authoritative
    * deny for that case. `alreadyProven` skips grafted conditions
    * {@link assertGraftedGatesBind} already proved by note identity (their
    * synthetic `.at` defeats this walk's location-based classification).
    */
   private async assertNoMisboundInheritedFilters(
      runnable: {
         getPreparedQuery(): Promise<unknown>;
      },
      alreadyProven: ReadonlySet<FilterCondition> = new Set(),
      site: AuthorizeGateSite = "entry_point",
      callerRegion?: CallerRegion,
   ): Promise<void> {
      const {
         struct,
         modelDef,
         compositeResolvedSourceDef,
         compiledUrl,
         queryLocation,
         pipeline,
      } = await this.resolveRunTargetStruct(runnable);
      const target = compositeResolvedSourceDef ?? struct;
      if (!target) return;
      try {
         assertInheritedSourceFiltersBind(
            target,
            modelDef,
            {
               callerText:
                  callerRegion?.kind === "span"
                     ? {
                          url: callerRegion.url,
                          fromLine: callerRegion.fromLine,
                       }
                     : callerRegion && compiledUrl
                       ? { url: compiledUrl, fromLine: 0 }
                       : undefined,
               queryLocation,
               virtualUrl:
                  callerRegion?.kind === "span" ? callerRegion.url : undefined,
               savedUrl:
                  callerRegion?.kind === "span"
                     ? callerRegion.savedUrl
                     : undefined,
            },
            this.siblingModelDefResolver,
            undefined,
            undefined,
            alreadyProven,
            struct,
            pipeline,
         );
      } catch (err) {
         recordRowLevelGateDecision("denied_by_gate", site);
         // The MODEL alias, never the raw struct name: on a table source
         // `name` is the physical table identifier (`duckdb:orgtable`).
         const named = struct ?? target;
         const label = (named as { as?: string }).as || named.name;
         const message = errMessage(err);
         const unverified =
            err instanceof InheritedFilterUnverifiedError ? err : undefined;
         throw this.inheritedFilterDenial(
            label,
            unverified,
            message,
            callerRegion,
            "where",
         );
      }
   }

   /**
    * The denial for a grafted gate whose condition the model's own text
    * rebinds ({@link graftedGateRebindByModel}), said as a problem in the
    * model rather than a gate's refusal; undefined, leaving the gate's own
    * denial, for any other failure, and for a caller missing a given a gate
    * reads, whom the gate refuses anyway. A lock is decided before any
    * graft, so a caller it refuses never reaches this.
    */
   private modelRebindDenial(
      err: unknown,
      rowLevel: readonly RowLevelGraftEntry[],
      givens: Record<string, GivenValue>,
      region: CallerRegion | undefined,
   ): AccessDeniedError | undefined {
      if (!(err instanceof ReboundGraft)) return undefined;
      if (!suppliedEveryGiven(rowLevel, givens)) return undefined;
      // Named for the graft whose gate failed, not the run target: a caller
      // join into a rebound source names that source.
      return this.inheritedFilterDenial(
         err.label,
         err.refusal,
         err.refusal.message,
         region,
         "access_filter",
      );
   }

   /**
    * The denial for a filter `source` inherits that could not be verified on
    * it (an author `where:`, or an `#(access_filter)` the model's own text
    * rebinds): counted, and logged at info with what the author needs to
    * find it, while the caller is told only the reason class.
    */
   private inheritedFilterDenial(
      source: string,
      unverified: InheritedFilterUnverifiedError | undefined,
      message: string,
      callerRegion: CallerRegion | undefined,
      kind: "where" | "access_filter",
   ): AccessDeniedError {
      const reason = unverified?.reason ?? inheritedFilterReasonOf(message);
      recordInheritedFilterUnverified(reason);
      logger.info(INHERITED_FILTER_DENY_LINE[kind], {
         modelPath: this.modelPath,
         source,
         reason,
         kind,
         ...(unverified?.filter.text !== undefined
            ? { filter: unverified.filter.text }
            : {}),
         ...(unverified?.filter.declaringSource !== undefined
            ? { declaringSource: unverified.filter.declaringSource }
            : {}),
         ...declaringFileOf(unverified?.filter, callerRegion),
         error: message,
      });
      return AccessDeniedError.inheritedFilterUnverified(source, reason, kind);
   }

   /**
    * Prove every grafted condition landed on the recompiled query's run target
    * (or the caller join it was grafted for), turning a graft that silently
    * failed to attach into a REFUSAL instead of a leak. Matches `code`
    * against `filterList`, recursing into a `query_source`'s base where the
    * graft actually sits, bounded to {@link MAX_GATE_PROOF_DEPTH}; anything
    * not found is absent. Throws if any condition is absent.
    *
    * It inspects the IR, NOT the SQL: it cannot catch Malloy keeping
    * `filterList` in the IR but no longer honoring it in SQL generation. Do
    * not describe it as proof of that.
    */
   private async assertGateLanded(
      recompiled: QueryMaterializer,
      grafts: ReadonlyArray<{
         condition: FilterCondition;
         landing?: DerivationLanding;
         callerJoinPath?: CallerJoinPath;
      }>,
   ): Promise<void> {
      const prepared = await recompiled.getPreparedQuery();
      const view = preparedQueryView(prepared);
      const modelDef = view.modelDef ?? this.modelDef;
      // MIRROR the compiler's precedence (`compositeResolvedSourceDef ??
      // structRef`), never a union: checking the struct that does not
      // generate SQL would let unfiltered rows pass behind a green proof.
      // A string `structRef` names a `contents` entry; an object one IS it.
      const struct = resolveStructRef(sqlTargetRef(view), modelDef);
      for (const { condition, landing, callerJoinPath } of grafts) {
         // A caller join's graft is proven on that join, found again by the
         // path the walk recorded; the run target's on the run target.
         const site = callerJoinPath
            ? (locateCallerJoin(prepared as PreparedQueryIr, callerJoinPath) as
                 | SourceDef
                 | undefined)
            : struct;
         // A gate read on a derivation's base must sit on exactly that base's
         // copy, never on another level that happens to carry the same text.
         const landed =
            landing === undefined
               ? condition.code !== undefined &&
                 this.filterListContainsCode(site, modelDef, condition.code, 0)
               : condition.code !== undefined &&
                 (
                    derivationLevel(site, landing, modelDef?.contents)
                       ?.filterList ?? []
                 ).some((f) => f.code === condition.code);
         if (!landed) {
            throw new Error(
               "a row-level gate condition did not land on the recompiled query",
            );
         }
      }
   }

   /** Depth bound for {@link assertGateLanded}'s query-source base recursion. */
   private static readonly MAX_GATE_PROOF_DEPTH = 8;

   private filterListContainsCode(
      struct: SourceDef | undefined,
      modelDef: ModelDef | undefined,
      code: string,
      depth: number,
   ): boolean {
      return (
         this.resolveFilterListLandingStruct(struct, modelDef, code, depth) !==
         undefined
      );
   }

   /**
    * The struct in `struct`'s query-source chain whose OWN `filterList`
    * carries `code`: the landing site a grafted condition must bind against
    * (a `query_source`'s visible struct is its output columns, not the inner
    * base). `undefined` beyond {@link MAX_GATE_PROOF_DEPTH} (fail closed).
    */
   private resolveFilterListLandingStruct(
      struct: SourceDef | undefined,
      modelDef: ModelDef | undefined,
      code: string,
      depth: number,
   ): SourceDef | undefined {
      if (!struct || depth > QueryGovernor.MAX_GATE_PROOF_DEPTH)
         return undefined;
      if (struct.filterList?.some((f) => f.code === code)) return struct;
      const duck = struct as unknown as {
         type: string;
         query?: {
            structRef?: SourceDef | string;
            compositeResolvedSourceDef?: SourceDef | string;
         };
      };
      if (duck.type === "query_source" && modelDef) {
         // Same mirrored compiler precedence as `assertGateLanded`.
         const ref =
            duck.query?.compositeResolvedSourceDef ?? duck.query?.structRef;
         const base = typeof ref === "string" ? modelDef.contents[ref] : ref;
         if (base && isSourceDef(base)) {
            return this.resolveFilterListLandingStruct(
               base,
               modelDef,
               code,
               depth + 1,
            );
         }
      }
      return undefined;
   }

   /**
    * Gate ad-hoc `/compile` text before compiling: the advisory
    * {@link OracleGuard.beforeCompileText}. Kept as a method for callers and
    * specs written against it; the compiled backstop
    * ({@link assertAuthorizedForRunnable}) is the authority.
    */
   public async assertAuthorizedForText(
      text: string,
      givens: Record<string, GivenValue>,
      /** `wholeFile`: file or package scope, where the text is the author's file. */
      options?: { wholeFile?: boolean },
   ): Promise<void> {
      await this.oracle.beforeCompileText(text, givens, options);
   }

   /**
    * Pre-decide every locked source, and every named query over one, whose
    * name appears in the code of `text` (not in a comment or a string
    * literal; see {@link collectIdentifierNames}) and is not already in
    * `decided`. Parens, compose, joins and chains never have to be
    * recognized; a field that merely shares a locked name is refused too, and
    * only for a caller that lock already refuses.
    *
    * One exception: a join the admitted run target declares, named only as
    * the head of a path (`species.name`, `species.*`). Its fields are already
    * published through the run target, and a gate on a joined source does
    * not fire on a query that enters through the join (docs/authorize.md),
    * so deciding the joined source's lock here would refuse a query that the
    * same join under another alias answers. Any other use of the name in
    * code (bare, as a run target, in a join the caller writes) is still
    * decided. So are two cases that only fail closed: a path through another
    * join (`a.species.name`), and a run target the caller declares over a
    * model source (`source: mine is obs`), which is not in the model.
    */
   private async assertLocksOnAppearingNames(
      text: string,
      givens: Record<string, GivenValue>,
      bypassAuthorize: boolean,
      decided: Set<string>,
      /** The run target, already decided and admitted before this scan. */
      admittedRunTarget?: string,
   ): Promise<void> {
      if (!this.declaresAnyGate()) return;
      const throughJoin = declaredSourceJoinAliases(
         this.modelDef,
         admittedRunTarget,
      );
      const pathHeads =
         throughJoin.size > 0 ? namesOnlyAsPathHeads(text) : new Set<string>();
      for (const name of collectIdentifierNames(text)) {
         if (throughJoin.has(name) && pathHeads.has(name)) continue;
         // Off the surface, the name is not one caller text can read: a use
         // of it is the caller's own name, or names nothing.
         if (this.offSurface(name)) continue;
         const asQuery = this.queries?.find((q) => q.name === name)?.sourceName;
         // A query on the surface reads its source whatever caller text can
         // name: that source's lock is the model's.
         const throughQuery =
            asQuery !== undefined &&
            (this.entryPointGatesBySource.get(name)?.length ?? 0) === 0 &&
            (this.allEntryPointGatesBySource.get(asQuery)?.length ?? 0) > 0;
         const source =
            (this.entryPointGatesBySource.get(name)?.length ?? 0) > 0
               ? name
               : throughQuery
                 ? asQuery
                 : undefined;
         if (!source || decided.has(source)) continue;
         decided.add(source);
         await this.assertAuthorized(
            source,
            givens,
            bypassAuthorize,
            undefined,
            throughQuery,
         );
      }
   }

   /**
    * The `/compile` backstop once a runnable exists: the same entry-point rule
    * as the query path ({@link assertAuthorizedForAllSources}), resolved from
    * the compiled `structRef`, so named-query and multi-statement indirection
    * cannot dodge it. No bypass argument (see {@link assertAuthorizedForText}).
    */
   public async assertAuthorizedForRunnable(
      runnable: { getPreparedQuery(): Promise<unknown> },
      givens: Record<string, GivenValue>,
      /** Where the caller's appended text sits, at `/compile` append scope. */
      callerRegion?: CallerRegion,
   ): Promise<CheckedRunnable> {
      return this.assertAuthorizedForAllSources(runnable, givens, false, {
         checkOnly: true,
         callerRegion,
      });
   }

   /**
    * Resolve the source a compiled query reads from its `structRef` — the
    * authoritative answer, immune to how a request names the query.
    * Undefined if it cannot be determined.
    */
   public async resolveAuthorizeSourceFromRunnable(runnable: {
      getPreparedQuery(): Promise<unknown>;
   }): Promise<string | undefined> {
      try {
         // `as || name`: an empty alias falls through to the name.
         return await runTargetSourceOf(runnable);
      } catch {
         // Can't resolve — caller simply has no name to gate on here.
      }
      return undefined;
   }

   /**
    * Resolve the run target of an ad-hoc query to the model-defined source
    * whose `#(filter)`s apply, following derivation declarations: the filter
    * belongs to the source, not the name it is read under. Undefined when the
    * target does not derive from a protected source.
    *
    * Scans {@link stripMalloyCommentsAndLiterals} text, because a missed name is
    * served unfiltered with no post-compile backstop: in raw text a comment can
    * erase a derivation edge, and a declaration or `run:` forged inside a
    * literal or comment can replace a base or re-point the target.
    *
    * Limitation: a derivation through a named `query:` is not followed (this
    * resolves a single source name).
    */
   public resolveFilterSource(query?: string): string | undefined {
      if (!query) return undefined;
      const scanned = stripMalloyCommentsAndLiterals(query);
      const target = extractRunTargetSourceName(scanned);
      if (!target) return undefined;

      const aliasOf = buildSourceAliasMap(scanned);

      // Walk the derivation chain until we hit a protected source or run out.
      let current: string | undefined = target;
      const seen = new Set<string>();
      while (current && !seen.has(current)) {
         // A name off the surface is the caller's own here (surface_view.ts):
         // its filters are not the model source's.
         if (this.filterMap.has(current) && !this.offSurface(current)) {
            return current;
         }
         seen.add(current);
         current = aliasOf.get(current);
      }
      return undefined;
   }

   /**
    * Span equality stands in for object identity: Malloy doesn't guarantee
    * the same struct object survives from `modelDef.contents` to a query's
    * compiled IR, so reference equality under-matches the unmodified case.
    */
   private sameDeclarationLocation(
      a: { location?: unknown },
      b: { location?: unknown },
   ): boolean {
      const la = a.location as
         | { url: string; range: { start: unknown; end: unknown } }
         | undefined;
      const lb = b.location as
         | { url: string; range: { start: unknown; end: unknown } }
         | undefined;
      if (!la || !lb) return false;
      return (
         la.url === lb.url &&
         JSON.stringify(la.range.start) === JSON.stringify(lb.range.start) &&
         JSON.stringify(la.range.end) === JSON.stringify(lb.range.end)
      );
   }

   /**
    * `!field.e` closes the `except: name; dimension: name is other` shape —
    * name equality alone can't tell that apart from a genuinely untouched column.
    */
   private fieldIsUnaliased(struct: SourceDef, name: string): boolean {
      const field = struct.fields?.find(
         (f) => ((f as { as?: string }).as ?? f.name) === name,
      );
      return !!field && field.name === name && !(field as { e?: unknown }).e;
   }

   /**
    * Fail-closed guard for `#(filter)` injection (see `./filter_binding_guard`).
    * `declaringSourceName` is the source `getFilters` resolved the definitions
    * from; `runnable` is the compiled query the injected `where:` will run
    * against, so this reads the struct Malloy will execute.
    *
    * `declaringSourceName` may be a DERIVED name: `filterMap` stores an entry
    * under every inheriting derivation, and comparing a derived struct to
    * itself is vacuous. So each filter's true declaring struct is re-resolved
    * with {@link findFilterAnnotationDeclaringSource} (also via
    * {@link siblingModelDefResolver}). Without a resolver (outside a Package),
    * the `sameDeclarationLocation`/`fieldIsUnaliased` pair covers the one case
    * of running `candidateStruct` directly; `fieldIsUnaliased` catches a
    * same-name redeclare.
    */
   public async assertFilterAnnotationsBindToDeclaringSource(
      runnable: { getPreparedQuery(): Promise<unknown> },
      declaringSourceName: string,
      filters: readonly FilterDefinition[],
   ): Promise<void> {
      try {
         const { struct, modelDef, compositeResolvedSourceDef } =
            await this.resolveRunTargetStruct(runnable);
         const executedStruct = compositeResolvedSourceDef ?? struct;
         // The runnable's own compiled `modelDef`, not `this.modelDef`: for a
         // notebook the latter can lack an imported base source and deny a
         // legitimate inheritance.
         if (!executedStruct || !modelDef) {
            throw new Error("a #(filter) run target could not be resolved");
         }
         const candidateStruct = modelDef.contents[declaringSourceName];
         if (!candidateStruct || !isSourceDef(candidateStruct)) {
            throw new Error(
               `a #(filter) declaring source "${declaringSourceName}" could not be resolved`,
            );
         }
         for (const filter of filters) {
            const declaringStruct =
               findFilterAnnotationDeclaringSource(
                  candidateStruct,
                  modelDef,
                  filter,
                  parseFilterAnnotation,
                  this.siblingModelDefResolver,
               ) ??
               (this.sameDeclarationLocation(candidateStruct, executedStruct) &&
               this.fieldIsUnaliased(candidateStruct, filter.dimension)
                  ? candidateStruct
                  : undefined);
            if (!declaringStruct) {
               throw new Error(
                  "a #(filter) dimension's declaring source could not be resolved",
               );
            }
            assertFilterDimensionBindsToDeclaringSource(
               declaringStruct,
               executedStruct,
               filter.dimension,
            );
         }
      } catch (err) {
         logger.debug("#(filter) annotation binding check failed; denying", {
            modelPath: this.modelPath,
            error: errMessage(err),
         });
         throw AccessDeniedError.forSource(declaringSourceName);
      }
   }
}

/**
 * Whether `modelDef` carries a gate annotation (`#(authorize)` or
 * `#(access_filter)`) anywhere: sources, fields and `annotations.inherits`
 * chains across `contents` and `sourceRegistry`, plus what a derivation hop
 * reaches outside both collections:
 *  - a `query_source`'s base imported from another file is an INLINE
 *    `SourceDef` on `query.structRef`, not a name in `contents`;
 *  - a composite's resolved member (`query.compositeResolvedSourceDef`) is
 *    synthesized and in neither collection;
 *  - an imported composite's members, and the source an imported named query
 *    runs on, are inline too.
 *
 * It must answer `true` whenever `gatePlan` finds a gate on any entry point;
 * `gate_walk_differential.spec.ts` checks that over the gate corpora.
 * Unreadable IR returns `true`, so inexactness errs toward walking.
 */
export function anyAuthorizeNoteIn(modelDef: ModelDef): boolean {
   try {
      const structs: SourceDef[] = [];
      for (const obj of Object.values(modelDef.contents)) {
         if (isSourceDef(obj)) structs.push(obj);
         else if (obj.type === "query" && typeof obj.structRef !== "string") {
            structs.push(obj.structRef);
         }
      }
      for (const value of Object.values(modelDef.sourceRegistry ?? {})) {
         const entry = value.entry;
         if (entry.type === "source_registry_reference") continue;
         if (isSourceDef(entry)) structs.push(entry);
      }
      return carriesGateNote(structs, modelDef);
   } catch {
      return true;
   }
}

/**
 * Whether any of `roots`, or a source one is built on (a derivation's base, a
 * composite's members), carries a gate annotation. A source one joins is not
 * followed: an author's join is not gated.
 */
function carriesGateNote(
   roots: readonly SourceDef[],
   modelDef: ModelDef,
): boolean {
   const structs = new Set(roots);
   // A `Set` iterates what is added while it runs.
   for (const struct of structs) {
      for (const next of [
         resolveQuerySourceBase(struct, modelDef),
         resolveCompositeResolvedBase(struct),
      ]) {
         if (next) structs.add(next);
      }
      if (struct.type === "composite") {
         for (const member of struct.sources) structs.add(member);
      }
   }
   // `annotationTexts` (whole chain), not `ownLevelNoteTexts`: a stray
   // annotation on the deriving statement demotes the gate to
   // `annotations.inherits`.
   const gated = (annotations: Parameters<typeof annotationTexts>[0]) =>
      containsAuthorizeAnnotationTag(annotationTexts(annotations) ?? []);
   return [...structs].some(
      (struct) =>
         gated(struct.annotations) ||
         // A join field carries the joined source's own notes.
         struct.fields.some(
            (field) => !("join" in field) && gated(field.annotations),
         ),
   );
}

/**
 * A build's query that depends on a caller: it carries a gate, reads a given,
 * or its gate walk or given usage cannot be read
 * ({@link QueryGovernor.governBuild}). Never retryable: the same text refuses
 * the same way. A build reports it under the finding code its planner uses
 * for the same refusal, `extract-caller-dependent`.
 */
export class BuildQueryCallerDependentError extends Error {
   constructor(
      readonly reason: "gate" | "given" | "unproven",
      readonly source: string,
   ) {
      super(
         reason === "gate"
            ? `${source} carries a gate (#(access_filter) or #(authorize)), and a build has no caller to decide it for: a table built from it would hold rows some callers may not read`
            : reason === "given"
              ? `${source} reads a given, and a build has no caller to supply it: a table built from it would hold one caller's rows for every caller`
              : `whether ${source} carries a gate or reads a given could not be decided, so it is refused as if it did: a build never reads rows a gate could withhold`,
      );
      this.name = "BuildQueryCallerDependentError";
   }
}

/** The `sourceID` of a `structRef`: a `contents` name or an inline struct. */
function sourceIdOf(
   ref: unknown,
   contents: Record<string, unknown>,
): string | undefined {
   const struct = typeof ref === "string" ? contents[ref] : ref;
   const id = (struct as { sourceID?: unknown } | undefined)?.sourceID;
   return typeof id === "string" ? id : undefined;
}

/** A stage compared by content, its own source locations left out. */
function stageKey(stage: unknown): string | undefined {
   if (!stage || typeof stage !== "object") return undefined;
   return JSON.stringify(stage, (key, value: unknown) =>
      key === "location" ? undefined : value,
   );
}
