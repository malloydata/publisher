// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The served model on `virtual`: one model's served copy (served_copy.ts),
 * compiled once per binding set and answering queries the router sends it
 * (the router's served leg).
 *
 * It reads a source's own table, `#(materialize)` or v1 `#@ persist`
 * (never a rollup's or a persisted view's), in the source's own database
 * (`deriveDatabaseServeBindings`, bind.ts): read through the source's own
 * connection, which the package's connections already hold.
 * A compile failure leaves the model's sources answering live and is
 * reported as a coded package warning.
 */

import { compileFacts } from "../../model/compile_facts";
import {
   surfaceOf,
   callerModelDef,
   currentSurfaceRule,
} from "../../governance/surface_view";
import { activeName, fieldNameOf, fieldNames } from "../../model/ir/fields";
import type { AuthorReroot } from "./served_copy_columns";
import { isDuckLakeCatalogUnavailable } from "../../duckdb/ducklake_catalog_unavailable";
import { CompiledCopyLanes, type CompileCopy } from "./served_copy_lanes";
import { requireUnique, verdictOf } from "../domain/key_check";
import {
   modelDefOf,
   primaryKeyOf,
   holdsZonedQuery,
   joinsZonedQuery,
   anyTimezone,
   dayCutZone,
   overZonedQuery,
   ownStageZone,
   queryTimezoneOf,
} from "../../model/ir/compiled_model";
import {
   MalloyError,
   MalloyConfig,
   type ModelDef,
   type ModelMaterializer,
   type QueryMaterializer,
} from "@malloydata/malloy";
import {
   collectEntryPointGates,
   type GraftRuntime,
   type GraftScope,
} from "../../governance/gate_classification";
import {
   classificationNotKept,
   gateDeclaringSourceResolves,
} from "../../governance/filter_binding_guard";
import { realpath } from "fs/promises";
import * as path from "path";
import { extractRerooterOf } from "../../extracts/extract_rerooter";
import {
   keyedOverlay,
   overlayKey,
   overlayKeyOfPath,
} from "../../core/overlay_key";
import {
   conflictingSqlEmbeds,
   ownSqlEmbedReach,
   sqlEmbedReads,
} from "./sql_embed_reads";
import { createEventLoopYielder } from "../../core/event_loop_yield";
import {
   makeHydrationRuntime,
   type ModelConnectionInput,
} from "../../model/model_runtime";
import { servedCopyConfig } from "./served_copy_config";
import { packageFiles } from "../text/package_files";
import { cutZonesOf, oneZone } from "./cut_zones";
import { fieldPathsIn } from "../reads/gate_paths";
import { detachedNode, SourceMap } from "../text/source_map";
import {
   type ServedCopyProblemReason,
   servesInPart,
} from "../domain/source_decline";
import type { MaterializePlan } from "../domain/table_plans";
import { rollingWindowsOf } from "../domain/read_time_terms";
import { bigIntegerReadOf, liveKeepsBigIntegers } from "../stored_column_types";
import {
   preparedQueryView,
   readPreparedQuery,
   resolveStructRefSource,
} from "../../model/ir/prepared_query";
import { joinedDefinitionOf, parametersOf } from "../../model/ir/source_graph";
import { buildVirtualMap, optsOutOfPersist } from "./bindings";
import {
   type Binding,
   type WrittenSaves,
   checkedKeyIs,
   type Pinned,
   pinNothing,
   readAt,
   type Snapshot,
} from "../domain/binding";
import { authorFileText, type DerivedSourceDef } from "../text/author_model";
import { storedMalloyTypeFor } from "../stored_column_types";
import {
   type JoinedTruncations,
   buildServedCopy,
   declaredBaseName,
   type InlinedJoin,
   type PairReroot,
   type Reroot,
   type ServedColumn,
   type ServedCopyRange,
   storedMalloyType,
   TIMEFRAMES,
} from "./served_copy";
import {
   SavedCopyMismatchError,
   savedCopyOf,
   servedCopyOf,
   type SavedServedCopy,
} from "./saved_copy";
import { type CopyReport, reportOf, rerootedIn } from "./copy_report";
import { failingReroots, rerootKey } from "./served_copy_containment";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { textOffset } from "../../core/text_span";
import {
   confirmedAncestors,
   declaredStageBase,
   keptAncestorChainOrDeclared,
} from "../text/kept_ancestors";
import { classificationFindingsBySource } from "../../governance/classification_findings";
import {
   readSourceClassifications,
   type IrField,
} from "../../governance/classification";
import { LegDecline, type ServedCopyDeclineCode } from "../domain/leg_decline";
import { EMBEDS_ALIKE } from "../../inputs/embedded_texts";
import {
   chooseForQuery,
   storedTablesReached,
   type WholeQueryChoice,
} from "./whole_query";
import { compiledTextReader, errMessage } from "../../../utils";
import {
   COMPILED_TEXTS,
   type ModelFacts,
   versionFact,
} from "../../model/version_facts";
import { type QueryReads, sourcesBuiltOn } from "../text/refined_sources";
import type {
   AnswerAttempt,
   Compiled,
   ServedCopyProblem,
   SourceDecline,
   SourceDeclines,
   VirtualMap,
} from "./served_copy_types";
import {
   chainZoneOf,
   checkGateColumnsKept,
   checkOptOut,
   checkRecordJoins,
   checkSourceZone,
   checkZonedColumns,
   hasEmbedsAlike,
   inlineBaseZoneOf,
   leftAsWritten,
   optOutDeclineOf,
   readsOptOuts,
   SOURCE_ZONE_DECLINE,
   sourceZoneDiffers,
   readersOf,
   readsInAnotherZone,
   readsRerootedTables,
   readZonesOf,
   stageReadsOf,
   checkArguments,
   tablesReached,
   recordJoinsRead,
   ZONED_TRUNCATION_REASON,
} from "./served_copy_checks";
import { reportQueryWalk } from "./query_walks";
import { carryJoinedAnnotationsByName } from "../../model/ir/joined_field_output";
import type { ScopeLane } from "./scope_facts";
import { compileStarted } from "./compile_timing";
import {
   bigIntegerOptionsOf,
   asWrittenBinding,
   bigIntegerReadsOf,
   columnRefOf,
   leftOutDetail,
   leftOutPhrase,
   leftOutPhraseOf,
   liveTypesAsNative,
   queryOutputNames,
   materializedColumnsOf,
   noCastPhrase,
   persistColumnsOf,
   planDimensionsOf,
   withLeftOut,
   type RerootSubject,
} from "./served_copy_columns";
import {
   baseDroppedProblems,
   keepInlinedJoins,
   refusalProblems,
   rerootedSourceIDsOf,
   rerootsLosing,
   withoutLeftOutColumn,
   withoutPairs,
   type BuiltCopy,
   type CopyLoad,
   type CopyPassState,
   type LoadedCopy,
   type ServedCopyText,
} from "./served_copy_compiler";
import {
   blockPaths,
   checkPairTables,
   flatPairOf,
   pairBlockLane,
   pairRerootOf,
   pairsReadPerTable,
} from "./served_copy_pairs";
import { sha256Stream } from "../../address/digest";
import { COMPILE_ROOT } from "../../core/compile_root";

export type { ServedCopyProblem } from "./served_copy_types";

/** Every file `modelDef` imports, directly or not, by URL. */
function importedFileURLs(modelDef: unknown): string[] {
   const urls = new Set<string>();
   const walk = (tree: unknown, depth: number): void => {
      if (depth > 64 || typeof tree !== "object" || tree === null) return;
      for (const [url, below] of Object.entries(tree)) {
         if (urls.has(url)) continue;
         urls.add(url);
         walk(below, depth + 1);
      }
   };
   walk((modelDef as { dependencies?: unknown } | undefined)?.dependencies, 0);
   return [...urls];
}

/**
 * Whether `error` is a compile that reads a field the model lacks, named by a
 * path through one of `names` (or at a place the query text cannot show).
 */
function readsMissingName(
   names: ReadonlySet<string>,
   error: unknown,
   queryString: string,
): boolean {
   return missingNamesRead(names, error, queryString) !== undefined;
}

/**
 * The names of `names` a compile reading fields the model lacks reads, by
 * the paths the problems point at; empty when one such problem is at a place
 * the query text cannot show; undefined when it reads none of them.
 */
function missingNamesRead(
   names: ReadonlySet<string>,
   error: unknown,
   queryString: string,
): ReadonlySet<string> | undefined {
   if (!(error instanceof MalloyError)) return undefined;
   const read = new Set<string>();
   let any = false;
   for (const p of error.problems as {
      code?: string;
      at?: { range?: { start: { line: number; character: number } } };
   }[]) {
      if (p.code === undefined || !MISSING_FIELD_CODES.has(p.code)) continue;
      const start = p.at?.range?.start;
      const offset = start && textOffset(queryString, start);
      const path =
         offset === undefined
            ? undefined
            : /^[`A-Za-z0-9_.]+/.exec(queryString.slice(offset))?.[0];
      if (!path) {
         any = true;
         continue;
      }
      for (const part of path.split(".")) {
         const name = part.replace(/^`|`$/g, "");
         if (names.has(name)) {
            read.add(name);
            any = true;
         }
      }
   }
   return any ? read : undefined;
}

/** Malloy's codes for a compile that reads a field the model does not have. */
const MISSING_FIELD_CODES: ReadonlySet<string> = new Set([
   "field-not-found",
   "aggregate-source-not-found",
]);

/** The code on a package warning for a served copy that did not compile or re-root. */
export const SERVED_COPY_WARNING_CODE = "served-copy-not-served";

/** The author's files as the version read them, by URL ({@link authorFileText}). */
const AUTHOR_TEXTS = versionFact<Map<string, string | null>>(
   "author's file texts",
);

/** What the served copy reads from the model that owns it. */
interface ServedCopyHost {
   modelPath(): string;
   modelDef(): unknown;
   /** What the version knows of the model; undefined with no compile. */
   facts(): ModelFacts | undefined;
   /**
    * The package's own compile of the model file at `url` (a `file://` URL),
    * when the package holds one: a file this model imports compiles whole in
    * its copy, `.sql()` sources it does not import included. Absent, or
    * undefined, only this model's own `.sql()` sources are read.
    */
   siblingModelDef?(url: string): unknown;
   /**
    * The shape ({@link resultShapeOf}) of `queryString`'s result compiled
    * against the author's model, reading no table; undefined when it does
    * not compile there. Without it, a query reading a table whose re-root
    * leaves a column out is declined.
    */
   authorResultShape?(
      queryString: string,
      givens?: Record<string, unknown>,
   ): Promise<string | undefined>;
   /**
    * `queryString`'s prepared query compiled against the author's model
    * (`getPreparedQuery()`), reading no table: which source it runs against,
    * so a decline names only the columns that source and its joins leave
    * out. Absent, or a compile that fails, names every source's.
    */
   authorPreparedQuery?(queryString: string): Promise<unknown>;
   /**
    * Build the compiled copy's QueryModel once, so every query compiled
    * against it reuses it rather than building its own (the host's
    * `ensureSharedQueryModel`). Absent: each query builds its own.
    */
   ensureSharedQueryModel?(materializer: ModelMaterializer): Promise<void>;
   /**
    * A throwaway copy that only asks whether queries compile (a dry run's
    * view verdicts): what a served copy logs as a warning, it logs at debug,
    * since nothing is served.
    */
   quiet?: boolean;
   /** The package this model belongs to, for a log line. */
   packageName?: string;
   /** The package version this model belongs to, for a log line. */
   versionId?(): string | undefined;
   /**
    * Read a stored big-integer column as stored, with no exact-digit cast: a
    * chained build compiles the copy to SQL and never reads a value into
    * JavaScript, where the cast keeps every digit.
    */
   readsStoredIntegers?: boolean;
   /**
    * The model's tables, pinned now, for a caller outside a query: the
    * compile at bind, the warnings, a test. A query passes its own pin.
    * Absent, nothing is bound.
    */
   pinned?(): Pinned;
   /**
    * Compile one pass's files off this thread (the load worker) and hydrate
    * the compiled model here, in a runtime over `config`. Resolves undefined
    * when it cannot (no worker free now, or the job failed), and the pass
    * compiles inline; rejects with the compile's failure as the inline
    * compile throws it. Absent: every pass compiles inline.
    */
   compileElsewhere?(args: {
      packagePath: string;
      modelPath: string;
      config: MalloyConfig;
      /** The pass's files, by overlay key. */
      files: ReadonlyMap<string, string>;
      /** The pass's `virtualMap`, which a `.sql()` source's `%{}` reads. */
      virtualMap: VirtualMap;
   }): Promise<Awaited<ReturnType<CopyLoad>> | undefined>;
   /**
    * `config` with each schema read a published version's input contract
    * holds answered from it, for a pass compiled inline; undefined when the
    * model has no contract. The compiled model runs over `config` itself.
    */
   contractConfig?(config: MalloyConfig): MalloyConfig | undefined;
}

/** How many declined queries one compiled copy remembers before starting over. */
const DECLINED_LIMIT = 1000;

/**
 * Served copies whose compile failed on a re-root's own text, by the package
 * connections they compiled with, then by model, bindings and copy text: a
 * recompile of the same copy over the same tables (a reload, a rebind) takes
 * the same step back without compiling it again or warning again. Held for
 * a while only, since a failure can come from a table's schema at that
 * moment.
 */
const knownRerootFailures = new WeakMap<
   object,
   Map<string, { error: unknown; until: number }>
>();
const REROOT_FAILURE_TTL_MS = 10 * 60_000;

/**
 * How long a compile that threw is judged as failed before a verdict read
 * compiles it again (a query does at once).
 */
const ESCAPED_FAILURE_RETRY_MS = 30_000;
const REROOT_FAILURES_PER_CONFIG = 64;

/** The key a copy's failure is remembered under. */
function rerootFailureKey(
   packagePath: string,
   modelPath: string,
   bindings: readonly Binding[],
   overlay: ReadonlyMap<string, string>,
): string {
   // Its own framing, kept: a per-process failure memo key.
   const hash = sha256Stream();
   // The tables, by everything a binding says of one.
   hash.update(JSON.stringify(bindings)).update("\0");
   for (const [url, text] of [...overlay].sort(([a], [b]) =>
      a < b ? -1 : a > b ? 1 : 0,
   )) {
      hash.update(url).update("\0").update(text).update("\0");
   }
   return `${packagePath}\0${modelPath}\0${hash.hex()}`;
}

/**
 * Each re-rooted file of a package, keyed by its overlay key under every
 * spelling of the package's directory a compile may read it by (the compile
 * folder, and for an absolute import the package's own as configured and its
 * realpath, which the package's reader also accepts),
 * so an import through either reads the re-rooted text.
 */
export function rerootedOverlay(
   packageDirs: readonly string[],
   texts: ReadonlyMap<string, string>,
): Map<string, string> {
   const out = new Map<string, string>();
   for (const dir of new Set(packageDirs)) {
      for (const [modelPath, text] of texts) {
         out.set(overlayKeyOfPath(path.join(dir, modelPath)), text);
      }
   }
   return out;
}

/** One model's served copy. */
export class ServedCopyServe {
   private packagePath?: string;
   private packageConfig?: ModelConnectionInput;
   /** The log says it once for the file of a version. */
   private saidEmbedsAlike = false;
   /** Why a saved copy was not read, as last logged: each query tries it again. */
   private saidUnread?: string;
   private materializePlans: Readonly<Record<string, MaterializePlan>> = {};
   /** A declaration's definition from the package model that holds it. */
   private declarationOf?: (sourceID: string) => unknown;
   /** The compiled copy per pair-table block, and the compiles in flight. */
   private readonly lanes = new CompiledCopyLanes<Compiled>(
      (key, generation, bindings, lane, asOfMs) =>
         this.compile(key, generation, bindings, lane, asOfMs),
   );

   constructor(private readonly host: ServedCopyHost) {}

   /**
    * The package directory and connections the served copy compiles with, and
    * the build plan's generated `#(materialize)` sources by sourceID.
    */
   setContext(
      packagePath: string,
      packageConfig: ModelConnectionInput,
      materializePlans: Readonly<Record<string, MaterializePlan>> = {},
      declarationOf?: (sourceID: string) => unknown,
   ): void {
      this.packagePath = packagePath;
      this.packageConfig = packageConfig;
      this.materializePlans = materializePlans;
      this.declarationOf = declarationOf;
      this.invalidate();
   }

   /**
    * The `#(materialize)` tables of a pinned snapshot, which only the served
    * copy reads, keyed like every binding by the author's sourceID: every
    * one bound, or only those read at the pin. For the path report, which
    * places them on the queried source's chain.
    */
   materializeBindings(pinned: Pinned, which: "bound" | "fresh"): Binding[] {
      return (
         which === "bound" ? pinned.snapshot.bindings : pinned.fresh
      ).filter((b) => b.kind === "materialize");
   }

   /**
    * Whether any binding of `snapshot` could re-root a source (before
    * compiling).
    */
   hasBindings(snapshot: Snapshot = this.current().snapshot): boolean {
      return snapshot.bindings.some((b) => this.usable(b));
   }

   /**
    * Whether the served copy may read a binding: a source's own table, never
    * a rollup's or a persisted view's.
    */
   private usable(b: Binding): boolean {
      return b.kind === "persist" || b.kind === "materialize";
   }

   /** The host's tables, pinned now, for a caller outside a query. */
   private current(): Pinned {
      return this.host.pinned?.() ?? pinNothing();
   }

   /** Drop the compiled copy (the bindings or the model changed). */
   invalidate(): void {
      this.lanes.invalidate();
   }

   /**
    * Whether the compiled copy is the one a query pinned now reads: compiled
    * over the bindings fresh at the pin. Right after a bind it is not: the
    * compile at bind runs in the background, and until it lands the copy
    * kept is the previous bindings' (a query compiles its own, so it never
    * reads that one).
    */
   isCurrent(pinned: Pinned = this.current()): boolean {
      return this.lanes.keepsFor(0, this.copyBindings(pinned));
   }

   /**
    * Whether the copy has judged before and is no longer the one a query
    * pinned now reads ({@link isCurrent}): an invalidation dropped it, or
    * the tables moved since. Its last judgment is still what verdicts read
    * until it is compiled again. A copy that never judged is not stale,
    * known without pinning the tables (which builds the package's
    * snapshot), so asking every model of a package is cheap until one has.
    */
   isStale(pinned?: Pinned): boolean {
      if (!this.lanes.mayBeStale(0)) return false;
      return this.lanes.stale(0, this.copyBindings(pinned ?? this.current()));
   }

   /**
    * The bindings the compiled copy re-rooted that are still read at `atMs`
    * (all of them when it is absent). Past a table's freshness edge, and
    * before the commit at that edge replaces the copy, the copy kept still
    * re-roots it; a query compiles its own copy over what it pins, so only
    * what this copy reports must leave the lapsed table out. A recorded
    * fact checked against the caller's clock, no I/O.
    */
   private rerootedAt(compiled: Compiled, atMs: number | undefined): Binding[] {
      return atMs === undefined
         ? compiled.rerooted
         : compiled.rerooted.filter((b) => readAt(b, new Date(atMs)));
   }

   /**
    * The author `sourceID`s the compiled copy re-rooted on a stored table
    * (still read at `atMs`, when given), which are the sources it answers
    * from storage; undefined before the first compile.
    */
   rerootedSourceIDs(atMs?: number): ReadonlySet<string> | undefined {
      const compiled = this.lanes.judged(0);
      if (!compiled) return undefined;
      return new Set(
         this.rerootedAt(compiled, atMs).flatMap((b) => b.sourceIDs ?? []),
      );
   }

   /**
    * Lane 0's stored and re-rooted sources, for the scope facts a bind
    * records (`scope_facts.ts`): the sources whose tables the copy reads,
    * and those its answers report re-rooted. Undefined before a compile.
    */
   scopeLane(): ScopeLane | undefined {
      const compiled = this.lanes.kept(0);
      if (!compiled?.materializer) return undefined;
      return {
         stored: new Set(compiled.rerooted.flatMap((b) => b.sourceIDs ?? [])),
         rerooted: compiled.rerootedSourceIDs ?? new Set(),
      };
   }

   /**
    * The author `sourceID`s the compiled copy leaves as written because they
    * extend a source it re-rooted, and so answer from that source's table by
    * name (an extension with no table of its own); empty before the first
    * compile. Not one that opts out of persist, or whose served surface the
    * load-time checks flag: those are declined at query time.
    */
   servedThroughBaseSourceIDs(atMs?: number): ReadonlySet<string> {
      const compiled = this.lanes.judged(0);
      if (!compiled?.throughBase) return new Set();
      const declined = (id: string) =>
         !!compiled.optOutIDs?.has(id) || !!compiled.unsafeIDs?.has(id);
      return rerootedIn(
         this.rerootedAt(compiled, atMs),
         compiled.throughBase.filter(
            (e) => ![e.sourceID, ...e.chain].some(declined),
         ),
      ).throughBase;
   }

   /**
    * The author `sourceID`s the compiled copy re-roots, or serves through a
    * re-rooted base, whose row-level gate it cannot graft
    * ({@link gateCannotGraft}): their queries are declined and answered live.
    */
   gateDeclinedSourceIDs(compiled = this.lanes.judged(0)): ReadonlySet<string> {
      const out = new Set<string>();
      if (!compiled || !this.mayHaveRowLevelGates(compiled)) return out;
      const map = SourceMap.of(this.host.modelDef());
      for (const b of compiled.rerooted) {
         if (
            this.gateCannotGraft(compiled, b.sourceName) ||
            this.gateDeclinesEveryReader(compiled, map, b.sourceIDs ?? [])
         ) {
            for (const id of b.sourceIDs ?? []) out.add(id);
         }
      }
      for (const e of compiled.throughBase ?? []) {
         if (this.gateCannotGraft(compiled, e.sourceName)) out.add(e.sourceID);
      }
      return out;
   }

   /**
    * Whether a query on the author's source of this name would be declined
    * for a row-level gate the compiled copy cannot graft, as
    * {@link gateDeclinedSourceIDs} judges the sources it re-roots or reads
    * through a base: asked of a source left as written that the copy holds
    * no binding for (a refinement refused at plan). False before the first
    * compile.
    */
   gateDeclinesSource(name: string, compiled = this.lanes.judged(0)): boolean {
      if (!compiled || !this.mayHaveRowLevelGates(compiled)) return false;
      return this.gateCannotGraft(compiled, name);
   }

   /**
    * The author `sourceID`s a query is declined for when any source on its
    * chain is one (`checkOptOut`): each that opts out of persist, and each
    * whose served copy exposes a field the compile of record does not
    * classify or carry. Empty before the first compile.
    */
   chainDeclinedSourceIDs(
      compiled = this.lanes.judged(0),
   ): ReadonlySet<string> {
      return new Set([
         ...(compiled?.optOutIDs ?? []),
         ...(compiled?.unsafeIDs ?? []),
      ]);
   }

   /**
    * Whether a re-rooted source this model does not name (an import of an
    * import: held only as the base of the sources it names) is read here
    * only through sources whose row-level gate the copy cannot graft: every
    * query that would read its table is declined and answered live, so the
    * model does not read it.
    */
   private gateDeclinesEveryReader(
      compiled: Compiled,
      map: SourceMap,
      sourceIDs: readonly string[],
   ): boolean {
      if (sourceIDs.some((id) => map.node(id)?.name !== undefined)) {
         return false;
      }
      const reach = this.ancestorReach(map);
      const readers = [
         ...new Set(sourceIDs.flatMap((id) => reach.get(id) ?? [])),
      ].map((id) => map.node(id)?.name);
      return (
         readers.length > 0 &&
         readers.every(
            (name) =>
               name !== undefined && this.gateCannotGraft(compiled, name),
         )
      );
   }

   /** Whether the author's model names a row-level gate at all; read once. */
   private mayHaveRowLevelGates(compiled: Compiled): boolean {
      compiled.hasRowLevelGates ??= JSON.stringify(
         this.host.modelDef() ?? {},
      ).includes("access_filter");
      return compiled.hasRowLevelGates;
   }

   /**
    * Whether the author's source `name` carries a row-level gate whose
    * declaring source the served copy cannot resolve: a re-root that replaced
    * the source that declared it (a stored source over a same-file gated
    * base). The governor grafts the gate on this compile and would deny every
    * caller; the served copy declines instead, and live answers under the
    * author's gate.
    */
   private gateCannotGraft(compiled: Compiled, name: string): boolean {
      const authorModel = this.host.modelDef() as ModelDef | undefined;
      const authorStruct = authorModel?.contents[name];
      const copyStruct = (compiled.modelDef as ModelDef | undefined)?.contents[
         name
      ];
      if (!authorStruct || !copyStruct) return false;
      const gated = collectEntryPointGates(
         authorStruct as never,
         authorModel as never,
      ).some((g) => g.route === "access_filter");
      return (
         gated &&
         !gateDeclaringSourceResolves(
            copyStruct as never,
            compiled.modelDef as never,
            (url) => this.host.siblingModelDef?.(url) as ModelDef | undefined,
         )
      );
   }

   /** Why the last compile left sources unserved; empty before the first. */
   problems(): readonly ServedCopyProblem[] {
      return this.lanes.judged(0)?.problems ?? [];
   }

   /** The served copy's compiled model, compiling it first; for reading only. */
   async compiledModelDef(pinned: Pinned = this.current()): Promise<unknown> {
      return (await this.ensureCompiled(pinned)).modelDef;
   }

   /** Compile now (at bind), so warnings exist before the first query. */
   async prepare(pinned: Pinned = this.current()): Promise<void> {
      try {
         await this.ensureCompiled(pinned);
      } catch {
         // Recorded on the compiled result; serving falls through.
      }
   }

   /**
    * Compile `queryString` against the served copy. Throws when the served copy
    * cannot answer it (no binding, a compile failure, a query reading a source
    * the copy left out); the router then tries the next candidate.
    */
   async loadQuery(
      queryString: string,
      givens?: Record<string, unknown>,
      /** The query's pinned tables; a caller outside a query omits it. */
      pinned: Pinned = this.current(),
   ): Promise<{
      runnable: QueryMaterializer;
      virtualMap: VirtualMap;
      bindings: Binding[];
      tablesRead: Binding[];
      /** What the answer is judged to read for its gates: the tables it reads. */
      gateTablesRead: Binding[];
      /** The author sources the copy re-rooted on their tables, by `sourceID`. */
      rerootedSourceIDs: ReadonlySet<string>;
      /**
       * The served copy's compiled model, where a row-level gate is grafted
       * when this answer runs: the gate's text is the author's, kept in
       * the copy, so the graft and its proofs read the same compile that runs.
       */
      graftScope: GraftScope;
   }> {
      return this.answer(
         await this.ensureCompiled(pinned),
         queryString,
         givens,
         pinned,
      );
   }

   /**
    * The sources a query reads, by `sourceID`, each with the join path it is
    * reached through ("" for the queried source and what it derives from):
    * read from the author's compile, since the copy's failed. Undefined when
    * that compile is unavailable or fails.
    */
   private async queriedSourceIDs(
      compiled: Compiled,
      queryString: string,
   ): Promise<ReadonlyMap<string, string> | undefined> {
      if (!compiled.leftOutColumns?.size) return undefined;
      try {
         const prepared = await this.host.authorPreparedQuery?.(queryString);
         if (prepared === undefined) return undefined;
         const view = preparedQueryView(prepared);
         const modelDef = view.modelDef ?? this.host.modelDef();
         const struct = resolveStructRefSource(
            view.structRef,
            modelDef as never,
         );
         return struct ? sourceIDsReadThrough(struct, modelDef) : undefined;
      } catch {
         return undefined;
      }
   }

   /**
    * The attempt every check reads: the caller's text loaded on the copy,
    * its virtual map, and the memoized decline. Declines at once when the
    * copy re-roots nothing, or already declined this text.
    */
   private async beginAttempt(
      compiled: Compiled,
      queryString: string,
      givens: Record<string, unknown> | undefined,
   ): Promise<AnswerAttempt & { materializer: ModelMaterializer }> {
      if (!compiled.materializer || compiled.rerooted.length === 0) {
         const asWritten = leftAsWritten(compiled);
         throw new LegDecline("served_copy_not_served", asWritten?.detail, {
            message:
               compiled.problems[0]?.detail ??
               "no stored table is re-rooted in this model's served copy",
            ...(asWritten ? { tableIds: asWritten.tableIds } : {}),
         });
      }
      // A decline is remembered per text and per namespace the text compiled
      // in: the published surface, or the whole model (surface_view.ts).
      const memoKey = currentSurfaceRule()
         ? queryString
         : `\u0000whole\u0000${queryString}`;
      const declined = compiled.declined?.get(memoKey);
      if (declined !== undefined) throw declined;
      const decline = (
         reason: string,
         code: ServedCopyDeclineCode,
         callerDetail?: string,
         tableIds?: readonly string[],
      ): never => {
         const memo = (compiled.declined ??= new Map());
         if (memo.size >= DECLINED_LIMIT) memo.clear();
         const error = new LegDecline(code, callerDetail, {
            message: reason,
            ...(tableIds ? { tableIds } : {}),
         });
         memo.set(memoKey, error);
         throw error;
      };
      const compiling = async <T>(work: () => Promise<T>): Promise<T> => {
         try {
            return await work();
         } catch (error) {
            const zoned = new Set(
               [...(compiled.zonedLeftOut?.values() ?? [])].flatMap((n) => [
                  ...n,
               ]),
            );
            if (zoned.size > 0 && readsMissingName(zoned, error, queryString)) {
               decline(ZONED_TRUNCATION_REASON, "served_copy_time_zone");
            }
            // A stored column the re-root leaves out of its table's type (no
            // cast reads what the table holds as the source declares it: the
            // table altered outside a build, or the source retyped since).
            const leftOut = columnLeftOutDecline(
               compiled,
               error,
               queryString,
               await this.queriedSourceIDs(compiled, queryString),
            );
            if (leftOut) {
               decline(
                  "the query reads a stored column the served copy leaves out of its table's type",
                  "served_copy_column_left_out",
                  leftOut.detail,
                  leftOut.tableIds,
               );
            }
            throw error;
         }
      };
      const materializer = await surfaceOf(compiled.materializer);
      const virtualMap = buildVirtualMap(compiled.rerooted);
      await this.host.ensureSharedQueryModel?.(materializer);
      const runnable = materializer.loadRestrictedQuery(queryString);
      // The prepared query, read once, when a check needs it. No check
      // mutates it.
      let preparedRead: ReturnType<typeof readPreparedQuery> | undefined;
      const prepared = () => (preparedRead ??= readPreparedQuery(runnable));
      return {
         // Its models as the caller's text sees them, so a check that looks a
         // name up finds what the text's own compile found.
         compiled: callerCompiled(compiled),
         queryString,
         givens,
         runnable,
         virtualMap,
         decline,
         compiling,
         prepared,
         materializer,
      };
   }

   /**
    * {@link loadQuery} in one compiled copy: lane 0's first, then, for a query
    * that reads another block of a multi-path pair table, that block's copy.
    *
    * The checks run in a fixed order, and the first that declines names the
    * decline code: a gate the copy cannot graft, an opted-out source, a query
    * that reads no re-rooted table, a stored source read with other arguments
    * than its defaults, the source's zone, the result's shape, a
    * pair table's block, an aggregate over a record join, a pair table, the
    * query's time zone, a zoned column.
    */
   private async answer(
      compiled: Compiled,
      queryString: string,
      givens: Record<string, unknown> | undefined,
      pinned: Pinned,
   ): Promise<Awaited<ReturnType<ServedCopyServe["loadQuery"]>>> {
      const attempt = await this.beginAttempt(compiled, queryString, givens);
      const { runnable, virtualMap, prepared, decline } = attempt;
      await this.checkSourceDeclines(attempt, "chain");
      const { compiledSql, tablesRead } = await readsRerootedTables(attempt);
      const reached = await tablesReached(attempt, tablesRead);
      this.checkFresh([...tablesRead, ...reached], pinned);
      await checkArguments(attempt, reached);
      await checkGateColumnsKept(attempt, reached);
      await this.checkSourceDeclines(attempt, "zone");
      await this.checkResultShape(attempt, tablesRead);
      const pairsRead = await pairsReadPerTable(
         attempt,
         compiledSql,
         (compiled.pairs ?? []).filter((p) =>
            tablesRead.some((b) => b.tablePath === p.tablePath),
         ),
      );
      const lane = await pairBlockLane(attempt, pairsRead);
      if (lane !== undefined) {
         return this.answer(
            await this.ensureCompiled(pinned, lane),
            queryString,
            givens,
            pinned,
         );
      }
      await checkRecordJoins({
         ...recordJoinsRead(compiled, tablesRead, pairsRead),
         prepared,
         modelDef: compiled.modelDef,
         queryString,
         decline,
      });
      await checkPairTables(attempt, pairsRead);
      await this.checkTimeZone(attempt, reached);
      await checkZonedColumns(attempt, reached);
      return {
         runnable,
         virtualMap,
         bindings: compiled.rerooted,
         tablesRead,
         gateTablesRead: reached,
         rerootedSourceIDs: compiled.rerootedSourceIDs ?? new Set(),
         graftScope: {
            modelDef: compiled.modelDef as ModelDef,
            materializer: attempt.materializer,
            // Its own cache scope: a graft built on the served copy must never
            // be shared with one built on the author's model, and a new
            // compile (new bindings, a reload) starts afresh.
            // A block's copy of a multi-path pair table is a model of its
            // own (the same bindings, another block's rows).
            cacheScope: `served_copy\u0000${compiled.key}\u0000${compiled.lane}`,
            runtime: compiled.runtime,
         },
      };
   }

   /**
    * The declines that depend only on the queried source and this compile,
    * in the order the walks run them: `chain`, a gate the copy cannot graft
    * then an opted-out or unsafe source on its chain; `zone`, the zone it
    * computes in. They are read from what the copy's compile recorded for a
    * named source; a source written inline walks, and is counted.
    */
   private async checkSourceDeclines(
      attempt: AnswerAttempt,
      which: "chain" | "zone",
   ): Promise<void> {
      const walk = () =>
         which === "chain"
            ? (async () => {
                 await this.checkGateGraft(attempt);
                 await checkOptOut(attempt);
              })()
            : checkSourceZone(attempt);
      const recorded = await this.recordedDeclines(attempt, which);
      if (recorded === "unrecorded") {
         reportQueryWalk("served_copy_declines");
         return walk();
      }
      if (recorded) attempt.decline(recorded.reason, recorded.code);
   }

   /**
    * The decline the copy's compile recorded for the queried source, at
    * `which`; undefined for none, `unrecorded` for a source written inline
    * or one the compile did not record.
    */
   private async recordedDeclines(
      attempt: AnswerAttempt,
      which: "chain" | "zone",
   ): Promise<SourceDecline | undefined | "unrecorded"> {
      const { compiled, compiling, prepared } = attempt;
      const declines = compiled.sourceDeclines;
      if (declines === undefined) return "unrecorded";
      let structRef: unknown;
      if (which === "chain") {
         // Read the query's compile only where the walks would.
         if (!this.mayHaveRowLevelGates(compiled) && !readsOptOuts(compiled)) {
            return undefined;
         }
         structRef = (await compiling(prepared)).structRef;
      } else {
         if (compiled.authorModelDef === undefined) return undefined;
         try {
            structRef = (await prepared()).structRef;
         } catch {
            return SOURCE_ZONE_DECLINE;
         }
      }
      if (typeof structRef !== "string") return "unrecorded";
      const d = declines.get(structRef);
      if (d === undefined) return "unrecorded";
      return which === "chain" ? (d.graft ?? d.optOut) : d.zone;
   }

   /**
    * A row-level gate is grafted on this compile when the answer runs, and
    * the graft must find the source that declared it. A re-root that
    * replaced that source (a stored source over a same-file gated base)
    * leaves no declarer here, and the graft would deny every caller: the
    * query is declined instead, and the next candidate (live) answers it
    * under the author's gate.
    */
   private async checkGateGraft(attempt: AnswerAttempt): Promise<void> {
      const { compiled, decline, compiling, prepared } = attempt;
      if (this.mayHaveRowLevelGates(compiled)) {
         const { structRef } = await compiling(prepared);
         const struct = resolveStructRefSource<{ as?: string; name?: string }>(
            structRef,
            compiled.modelDef as never,
         );
         const name = struct?.as ?? struct?.name;
         if (name !== undefined && this.gateCannotGraft(compiled, name)) {
            decline(
               "a row-level gate on the queried source was declared on a source the served copy re-roots, so it cannot be grafted here",
               "served_copy_not_served",
            );
         }
      }
   }

   /**
    * A table whose re-root leaves a stored column out answers a query
    * naming that column live (it does not compile here), but a wildcard
    * (`select: *`, in the query or a view it calls) expands without it:
    * the answer would lack a column live returns. Such a query is
    * answered here only when its result has the shape the author's
    * compile gives it.
    */
   private async checkResultShape(
      attempt: AnswerAttempt,
      tablesRead: readonly Binding[],
   ): Promise<void> {
      const { compiled, queryString, givens, runnable, virtualMap } = attempt;
      const { decline, compiling } = attempt;
      if (tablesRead.some((b) => compiled.leftOutTables?.has(b.tablePath))) {
         const live = await this.host
            .authorResultShape?.(queryString, givens)
            .catch(() => undefined);
         // The author's compile failed: with these givens (one required and
         // missing, one of the wrong type), not with every caller's. The
         // decline is this caller's alone, so it is not remembered for the
         // query's text, which the memo is keyed by; every other decline
         // here compares result shapes, which no given's value changes.
         if (live === undefined) {
            throw new LegDecline("served_copy_not_served", undefined, {
               message:
                  "the author's compile of the query, which the served copy's result shape is checked against, failed",
            });
         }
         const served = resultShapeOf(
            await compiling(() =>
               compileFacts(runnable, {
                  virtualMap,
                  givens: givens as never,
               }),
            ),
         );
         if (live !== served) {
            // Only a zoned truncation left out of each table read: that is
            // the column the result lacks.
            const zonedOnly = tablesRead.every((b) => {
               const id = b.sourceIDs?.[0] ?? "";
               const zoned = compiled.zonedLeftOut?.get(id);
               return (compiled.leftOutColumns?.get(id) ?? []).every(
                  (n) => zoned?.has(n) === true,
               );
            });
            if (zonedOnly) {
               decline(ZONED_TRUNCATION_REASON, "served_copy_time_zone");
            }
            // The tables read that leave a column out, and why for each
            // column live's result has and the copy's lacks: a column of the
            // caller's own result, named as a query naming it would be.
            const leaving = tablesRead.filter((b) =>
               compiled.leftOutTables?.has(b.tablePath),
            );
            const lacking = namesLacking(live, served);
            const why = [
               ...new Set(
                  leaving.flatMap((b) =>
                     lacking.flatMap((n) => {
                        const phrase = compiled.leftOutWhy
                           ?.get(b.sourceIDs?.[0] ?? "")
                           ?.get(n);
                        return phrase === undefined ? [] : [phrase];
                     }),
                  ),
               ),
            ];
            decline(
               "the query's result includes a column the served copy leaves out of a stored table's type",
               "served_copy_not_served",
               why.length > 0
                  ? `the stored table cannot answer with live's columns: ${why.join("; ")}`
                  : "the query's result includes a column the stored table leaves out",
               leaving.map((b) => b.virtualHandle),
            );
         }
      }
   }

   /**
    * A query that reads a table in another zone than it was built in
    * ({@link readsInAnotherZone}) is answered live, whatever it reads, when
    * the table's rows depend on the zone: a `where:` the build evaluated in
    * its source's zone, a joined source's fields stored as a record (an
    * inlined join, a pair table's children), each as the build computed it
    * in its source's zone; or a rolling window, whose cut-off moves: Malloy
    * takes its offset in the zone's wall time, so across a daylight-saving
    * change a read at the build's own clock needs up to an hour older than
    * the build stored. A table's zone-dependent columns alone are decided
    * per column (`checkZonedColumns`). Asked of the caller's query for
    * every table, and of each query that reads the table
    * ({@link stageReadsOf}); either declines.
    */
   private async checkTimeZone(
      attempt: AnswerAttempt,
      tablesRead: readonly Binding[],
   ): Promise<void> {
      const { compiled, decline, prepared } = attempt;
      const zoned = tablesRead.filter(
         (b) =>
            compiled.computedTables?.has(b.tablePath) ||
            this.readsRollingWindow(b),
      );
      if (zoned.length === 0) return;
      const computed = zoned.some((b) =>
         compiled.computedTables?.has(b.tablePath),
      );
      const caller = readZonesOf(compiled, await prepared());
      const stages = await stageReadsOf(attempt);
      if (
         zoned.some(
            (b) =>
               readsInAnotherZone(compiled, caller, b) ||
               readersOf(stages, b).some((s) =>
                  readsInAnotherZone(compiled, s.zones, b),
               ),
         )
      ) {
         decline(
            computed
               ? "the query reads a table in another time zone than it was built in (its rows, or a joined source's stored fields, depend on it)"
               : "the query reads a table in another time zone than it was built in, which moves a rolling window's cut-off past what its table stores",
            "served_copy_time_zone",
         );
      }
   }

   /** Whether a binding stores a `#(materialize)` source with a rolling window. */
   private readsRollingWindow(binding: Binding): boolean {
      return (binding.sourceIDs ?? []).some(
         (id) =>
            rollingWindowsOf(this.materializePlans[id]?.readTimeTerms).length >
            0,
      );
   }

   /**
    * `decline` read again against the pin: a `served_copy_not_served` that
    * the pin caused, because a table on the queried source's chain is past
    * its freshness bound and was left out of the copy, is
    * `served_copy_stale`. Anything else is returned as it is.
    */
   async staleDeclineFor(
      decline: unknown,
      authorRunnable: QueryMaterializer,
      pinned: Pinned,
   ): Promise<unknown> {
      if (
         !(decline instanceof LegDecline) ||
         decline.code !== "served_copy_not_served"
      ) {
         return decline;
      }
      const fresh = new Set(this.freshBindings(pinned));
      const stale = pinned.snapshot.bindings.filter(
         (b) => this.usable(b) && !fresh.has(b),
      );
      if (stale.length === 0) return decline;
      let chain: string[];
      try {
         const prepared = await readPreparedQuery(authorRunnable);
         const modelDef = prepared.modelDef ?? this.host.modelDef();
         chain = SourceMap.of(modelDef).chainOf(
            resolveStructRefSource(prepared.structRef, modelDef as never),
         );
      } catch {
         return decline;
      }
      return staleOnChain(stale, chain)
         ? new LegDecline("served_copy_stale", undefined, {
              message:
                 "a table on the queried source's chain is past its freshness bound",
           })
         : decline;
   }

   /** The bindings the copy may read at the pin. */
   private freshBindings(pinned: Pinned): Binding[] {
      return pinned.fresh.filter((b) => this.usable(b));
   }

   /** The bindings the copy is compiled over for the pin. */
   private copyBindings(pinned: Pinned): Binding[] {
      return pinned.snapshot.models
         ? pinned.snapshot.bindings.filter((b) => this.usable(b))
         : this.freshBindings(pinned);
   }

   /** A saved copy reads every table bound: declines a query that reads one which the pin leaves out. */
   private checkFresh(read: readonly Binding[], pinned: Pinned): void {
      if (!pinned.snapshot.models) return;
      const fresh = new Set(pinned.fresh.map((b) => b.virtualHandle));
      const stale = read.filter((b) => !fresh.has(b.virtualHandle));
      if (stale.length === 0) return;
      // Not remembered on the copy: another pin may read them.
      throw new LegDecline("served_copy_stale", undefined, {
         message: "the query reads a table that is past its bound, or lost",
         tableIds: stale.map((b) => b.virtualHandle),
      });
   }

   /** What answers the whole of a query that reads these, at the pin. */
   async choiceFor(
      pinned: Pinned,
      {
         sourceIDs,
         live,
      }: {
         sourceIDs: ReadonlySet<string>;
         /** No table answers the query. */
         live: boolean;
      },
   ): Promise<WholeQueryChoice> {
      const form = await this.formAt(pinned);
      const reached = storedTablesReached(pinned, sourceIDs, form);
      return chooseForQuery(reached, form.exists, form.unread, live);
   }

   /**
    * The form that queries at the pin read: whether there is one, the tables it was
    * made without, by address, each with why, and those that no source of the file was
    * found to read, of which it says nothing.
    */
   private async formAt(pinned: Pinned): Promise<{
      exists: boolean;
      /** Reading it failed. */
      unread: boolean;
      leftOut: ReadonlyMap<string, ServedCopyProblemReason>;
      notFound: ReadonlySet<string>;
   }> {
      const form = await this.ensureCompiled(pinned);
      const leftOut = new Map<string, ServedCopyProblemReason>();
      const read = new Set(form.rerooted.map((b) => b.virtualHandle));
      const idsOf = (b: Binding) =>
         (b.sourceIDs ?? []).map(
            (id) => this.materializePlans[id]?.sourceID ?? id,
         );
      // An extension that its base's table answers has a table that is not read.
      const throughBase = new Set(
         (form.throughBase ?? []).map(({ sourceID }) => sourceID),
      );
      const notFound = new Set(
         this.copyBindings(pinned)
            .filter((b) => !idsOf(b).some((id) => throughBase.has(id)))
            .map((b) => b.virtualHandle)
            .filter((handle) => !read.has(handle)),
      );
      // One that could not be read says nothing of its sources: the next query tries again.
      const problems = form.escaped ? [] : form.problems;
      for (const { sourceID, sourceName, reason } of problems) {
         for (const b of this.copyBindings(pinned)) {
            const isIts = sourceID
               ? idsOf(b).includes(sourceID)
               : !sourceName || sourceName === b.sourceName;
            if (!isIts || read.has(b.virtualHandle)) continue;
            notFound.delete(b.virtualHandle);
            if (servesInPart(reason)) continue;
            // The first says why; what follows from it comes after.
            if (!leftOut.has(b.virtualHandle)) {
               leftOut.set(b.virtualHandle, reason);
            }
         }
      }
      return {
         exists: read.size > 0,
         unread: form.escaped === true,
         leftOut,
         notFound,
      };
   }

   /**
    * The copy for `lane` over `bindings`, to be saved: each one's `tablePath` is
    * its handle.
    */
   async compileOne(
      bindings: Binding[],
      lane: number,
   ): Promise<{ save: SavedServedCopy; report: CopyReport }> {
      const compiled = await this.compileOver("", 0, bindings, lane, 0);
      const report = reportOf(
         {
            modelPath: this.host.modelPath(),
            modelDef: this.host.modelDef(),
            rerooted: new Set(
               compiled.rerooted.flatMap((b) => b.sourceIDs ?? []),
            ),
            throughBase: new Set(),
            gateDeclined: this.gateDeclinedSourceIDs(compiled),
            gateDeclinesSource: (name) =>
               this.gateDeclinesSource(name, compiled),
            chainDeclined: this.chainDeclinedSourceIDs(compiled),
            problems: compiled.problems,
         },
         { compiled, bindings, plans: this.materializePlans },
      );
      return { save: savedCopyOf(compiled), report };
   }

   /**
    * The compiled copy for `lane` ({@link CompiledCopyLanes.ensure}): every
    * pair table that stores several inlined paths is read for its block of
    * that number (its last, past its own count), the rest of the copy as at
    * lane 0.
    */
   private ensureCompiled(pinned: Pinned, lane = 0): Promise<Compiled> {
      const { models } = pinned.snapshot;
      return this.lanes.ensure(
         this.copyBindings(pinned),
         lane,
         pinned.asOf.getTime(),
         models && this.savedIn(models),
      );
   }

   /** Reads a copy from `models` in place of compiling it. */
   private savedIn(models: WrittenSaves): CompileCopy<Compiled> {
      return async (key, generation, over, lane) => {
         const lanes = { key, generation };
         try {
            const save = await models.form(this.host.modelPath(), lane);
            // The file reads no table.
            if (!save)
               return { ...lanes, over, lane, rerooted: [], problems: [] };
            const copy = servedCopyOf(save.value as SavedServedCopy, over, {
               ...lanes,
               authorModelDef: this.host.modelDef(),
               authorIDOf: (id) => this.materializePlans[id]?.sourceID ?? id,
               over: {
                  packagePath: this.packagePath!,
                  config: servedCopyConfig(this.packageConfig!),
               },
            });
            if (hasEmbedsAlike(copy) && !this.saidEmbedsAlike) {
               this.saidEmbedsAlike = true;
               this.logCopyFailed(EMBEDS_ALIKE);
            }
            return copy;
         } catch (error) {
            this.logCopyUnread(
               error instanceof SavedCopyMismatchError
                  ? error.message
                  : errorCodeOf(error),
            );
            // The next query reads again what could not be read.
            return {
               ...lanes,
               over,
               lane,
               rerooted: [],
               escaped: true,
               problems: [
                  { reason: "compile_failed", detail: errMessage(error) },
               ],
            };
         }
      };
   }

   /**
    * The re-root for one binding, when it stores a source this model
    * declares (directly or through an import), else undefined.
    */
   private rerootFor(
      boundAs: Binding,
      map: SourceMap,
      problems: ServedCopyProblem[],
      reservedNames: readonly string[],
      lane = 0,
      /**
       * Keep a query-shaped source's zoned truncations, restated, for the
       * read checks a query runs (`checkZonedColumns`); a chained build runs
       * none, so it leaves them out.
       */
      restatesStageZoned = false,
   ): AuthorReroot | undefined {
      // `#(materialize)`: the binding is the generated build source's; its
      // plan names the author's source, by sourceID.
      const plan = boundAs.sourceIDs
         ?.map((id) => this.materializePlans[id])
         .find((p) => p !== undefined);
      const authorIDs = plan
         ? [plan.sourceID]
         : (boundAs.sourceIDs ??
           [map.sourceIDOf(boundAs.sourceName)].filter(
              (id): id is string => id !== undefined,
           ));
      const { node, declared } = this.authorNode(authorIDs, map);
      // Another model's source: not this served copy's to re-root.
      if (!node) return undefined;
      const sourceName = plan?.sourceName ?? boundAs.sourceName;
      const { asWritten, binding } = asWrittenBinding(boundAs, plan, node.def);
      const def = node.def as {
         fields?: unknown[];
         location?: { url?: string; range?: ServedCopyRange };
      };
      const url = def.location?.url;
      const range = def.location?.range;
      if (!url || !range) {
         problems.push({
            sourceName,
            sourceID: node.sourceID,
            reason: "no_declaration",
         });
         return undefined;
      }
      // The author's field of each name: its annotations, and the timeframe a
      // truncation carries, which the served copy restores on the field.
      const fieldsByName = new Map(
         (
            (def.fields ?? []) as {
               name?: unknown;
               as?: unknown;
               timeframe?: unknown;
            }[]
         ).map((f) => [activeName(f), f] as const),
      );
      const timeframeOf = (name: string) => {
         const tf = fieldsByName.get(name)?.timeframe;
         return typeof tf === "string" ? { timeframe: tf } : {};
      };
      let columns: ServedColumn[];
      let inlinedJoins: InlinedJoin[] = [];
      let columnsLeftOut: string[] = [];
      let joinedLeftOut: string[] = [];
      let joinedTruncations: JoinedTruncations[] = [];
      const leftOutWhy = new Map<string, string>();
      const subject: RerootSubject = {
         binding,
         node,
         sourceName,
         def,
         fieldsByName,
         timeframeOf,
         problems,
         storesOutputNames: asWritten,
         columnRef: columnRefOf(plan, fieldsByName),
         leftOutWhy,
      };
      if (plan && !asWritten) {
         const stored = materializedColumnsOf(
            subject,
            plan,
            restatesStageZoned,
         );
         if (!stored) return undefined;
         ({
            columns,
            columnsLeftOut,
            inlinedJoins,
            joinedLeftOut,
            joinedTruncations,
         } = stored);
      } else {
         const stored = persistColumnsOf(subject);
         if (!stored) return undefined;
         ({ columns, columnsLeftOut } = stored);
      }
      const declarable = this.declarableColumns(subject, {
         columns,
         columnsLeftOut,
      });
      if (!declarable) return undefined;
      ({ columns, columnsLeftOut } = declarable);
      const zoned = zonedTruncations(
         columns,
         def,
         fieldsByName,
         chainZoneOf(map, def) ?? inlineBaseZoneOf(def),
         restatesStageZoned,
      );
      joinedTruncations = [
         ...joinedTruncations,
         ...(zoned.joinedTruncations ?? []),
      ];
      if (zoned.leftOut.length > 0) {
         // Left out like any column no read gives exactly, with its own
         // reason when a query reads it (`ZONED_TRUNCATION_REASON`).
         columns = zoned.columns;
         columnsLeftOut = [...columnsLeftOut, ...zoned.leftOut];
         if (columns.length === 0) {
            problems.push({
               sourceName,
               sourceID: node.sourceID,
               reason: "column_types",
               ...leftOutDetail(subject, columnsLeftOut, zoned.leftOut),
            });
            return undefined;
         }
      }
      let pair: PairReroot | undefined;
      if (plan?.pair) {
         pair = this.pairOf(subject, plan, plan.pair, map, {
            reservedNames,
            lane,
            keepsZoned: restatesStageZoned,
         });
         if (!pair) return undefined;
         joinedLeftOut = [...joinedLeftOut, ...(pair.leftOut ?? [])];
         joinedTruncations = [
            ...joinedTruncations,
            ...(pair.joinedTruncations ?? []),
         ];
      }
      return {
         url,
         range,
         sourceName,
         ...(pair ? { pair } : {}),
         connectionAlias: binding.connectionName,
         virtualHandle: binding.virtualHandle,
         typeName: `${sourceName}__served`,
         ...(typeof (node.def as { queryTimezone?: unknown }).queryTimezone ===
         "string"
            ? { zone: (node.def as { queryTimezone: string }).queryTimezone }
            : {}),
         columns,
         reservedNames,
         // A dimension over a joined source's day reads a field the inlined
         // join leaves out too: its definition is dropped, like a stored
         // one's, so the source's other fields still compile.
         ...(plan && !asWritten
            ? planDimensionsOf(
                 plan,
                 columnsLeftOut.filter((c) => !zoned.joined?.has(c)),
              )
            : {}),
         ...(zoned.restated.length > 0
            ? { restatedTruncations: zoned.restated }
            : {}),
         ...(zoned.leftOut.length > 0 ? { zonedLeftOut: zoned.leftOut } : {}),
         ...(zoned.stageZoned
            ? { stageZonedTruncations: zoned.stageZoned }
            : {}),
         ...(joinedTruncations.length > 0 ? { joinedTruncations } : {}),
         ...(plan?.readTimeTerms?.length
            ? { readTimeTerms: plan.readTimeTerms }
            : {}),
         ...(inlinedJoins.length > 0 ? { inlinedJoins } : {}),
         // The inlined joins' fields left out join the source's own here,
         // past every reader of the own columns: a query reading one fails
         // its compile on the copy by its name, as for an own column.
         ...withLeftOut(subject, [...columnsLeftOut, ...joinedLeftOut]),
         // An `except:` naming a column the table does not store has nothing
         // to exclude on any re-root, v1 or `#(materialize)`.
         dropsUnstoredExcepts: true as const,
         ...(asWritten
            ? {
                 keepsIncludes: true as const,
                 outputNames: queryOutputNames(def.fields),
                 ...(refinesUnfilteredBase(map.node(node.sourceID), map)
                    ? { refinementRooted: true as const }
                    : {}),
                 ...(refinesNamedQuery(map.node(node.sourceID), map)
                    ? { queryRooted: true as const }
                    : {}),
              }
            : {}),
         sourceID: node.sourceID,
         authorDef: node.def,
         ...(declared ? { declaredAncestor: declared } : {}),
      } as AuthorReroot;
   }

   /**
    * The pair table's part of a re-root ({@link pairRerootOf}). Undefined,
    * with a `column_types` problem, when the table does not hold a column its
    * plan names or no read gives one exactly.
    */
   private pairOf(
      subject: RerootSubject,
      plan: MaterializePlan,
      planned: NonNullable<MaterializePlan["pair"]>,
      map: SourceMap,
      read: {
         reservedNames: readonly string[];
         lane: number;
         keepsZoned: boolean;
      },
   ): PairReroot | undefined {
      const { binding, def, node, sourceName, problems } = subject;
      const pair = pairRerootOf(
         plan,
         planned,
         def.fields ?? [],
         new Map(binding.schema.map((c) => [c.name, c.type])),
         map,
         [...read.reservedNames, ...plan.columns.map((c) => c.column)],
         readSourceClassifications(def.fields as IrField[] | undefined),
         read.lane,
         (field, column) =>
            bigIntegerReadOf(field, column, {
               ...bigIntegerOptionsOf(def, binding),
               inRecord: true,
            }),
         // The leaf's key check, as the build that wrote the table
         // recorded it in its contract (`pairLeafKeyChecksOf`), read only
         // while it checked the key the leaf declares now: nothing
         // re-addresses the table when the leaf's primary key moves.
         (sourceID) =>
            checkedKeyIs(
               binding.primaryKeyColumns,
               sourceID,
               primaryKeyOf(map.node(sourceID)?.def),
            ) && requireUnique(verdictOf(binding.primaryKeys?.[sourceID])),
         read.keepsZoned,
      );
      if (!pair) {
         problems.push({
            sourceName,
            sourceID: node.sourceID,
            reason: "column_types",
         });
      }
      return pair;
   }

   /**
    * The re-root's columns as its `type:` can declare them: a big integer
    * read through its native type, and a column no declaration reads back as
    * live does left out (`columnsLeftOut`). Undefined, with a `column_types`
    * problem, when no column is left or one cannot be declared.
    */
   private declarableColumns(
      subject: RerootSubject,
      kept: { columns: ServedColumn[]; columnsLeftOut: string[] },
   ): { columns: ServedColumn[]; columnsLeftOut: string[] } | undefined {
      const { binding, node, sourceName, def, fieldsByName, problems } =
         subject;
      let { columns, columnsLeftOut } = kept;
      // A column live answers above 2^53 (a BIGINT) is
      // read through its native type, which keeps every digit; one no cast
      // reads exactly is left out, so only a query reading it answers live.
      const ownReads = bigIntegerReadsOf(
         columns,
         def.fields,
         def,
         binding,
         subject.storesOutputNames,
         this.host.readsStoredIntegers,
      );
      columns = columns.flatMap((c) => {
         if (!ownReads.has(c.name)) return [c];
         const nativeCast = ownReads.get(c.name);
         if (nativeCast) return [{ ...c, nativeCast }];
         columnsLeftOut.push(c.name);
         subject.leftOutWhy.set(c.name, leftOutPhraseOf(subject, c));
         return [];
      });
      // A stored scalar whose field live types as a warehouse-native type
      // (`sql native`: a UUID, a Postgres `jsonb` or composite stored as
      // text) would be declared a `string`: another type than live's and,
      // for some, other text. Left out, so only a query reading it answers
      // live. Decided from live's field type, never from a value.
      columns = columns.flatMap((c) => {
         if (
            !liveTypesAsNative(fieldsByName.get(c.name)) ||
            storedMalloyType(c.type) === undefined
         ) {
            return [c];
         }
         columnsLeftOut.push(c.name);
         subject.leftOutWhy.set(c.name, leftOutPhraseOf(subject, c));
         return [];
      });
      if (columns.length === 0) {
         problems.push({
            sourceName,
            sourceID: node.sourceID,
            reason: "column_types",
            ...leftOutDetail(subject, columnsLeftOut),
         });
         return undefined;
      }
      // A column the `type:` cannot declare faithfully would fail the whole
      // model's copy, not just this source. It is left out (a nest a
      // warehouse stores as a type Malloy cannot read back, a list or
      // struct whose field live types as something else, or a Postgres
      // `bytea` the build kept as a BLOB, say), so only a query that reads
      // it answers live; a source with no column left goes to its fallback.
      // A stored list or struct is declared in live's shape, or left out
      // when no declaration reads it back as live does
      // (`storedMalloyTypeFor`).
      const keepsBigIntegers = liveKeepsBigIntegers(
         (def as { dialect?: unknown }).dialect,
      );
      const nestedDeclaration = (c: ServedColumn) =>
         nestedDeclarationOf(
            c.type,
            fieldsByName.get(c.name),
            keepsBigIntegers,
         );
      columns = columns.map((c) => {
         const declared = nestedDeclaration(c);
         return declared && declared !== storedMalloyType(c.type)
            ? { ...c, declaredType: declared }
            : c;
      });
      const undeclarableColumn = (c: ServedColumn) =>
         storedMalloyType(c.type) === undefined ||
         nestedDeclaration(c) === undefined;
      const undeclarable = columns
         .filter(undeclarableColumn)
         .map((c) => c.name);
      for (const c of columns.filter(undeclarableColumn)) {
         subject.leftOutWhy.set(
            c.name,
            leftOutPhrase(
               subject.columnRef(c.name),
               fieldsByName.get(c.name),
               c.type,
            ),
         );
      }
      if (undeclarable.length > 0 && undeclarable.length < columns.length) {
         columns = columns.filter((c) => !undeclarable.includes(c.name));
         columnsLeftOut = [...columnsLeftOut, ...undeclarable];
      }
      if (columns.some(undeclarableColumn)) {
         problems.push({
            sourceName,
            sourceID: node.sourceID,
            reason: "column_types",
            detail: undeclarable
               .map((n) => subject.leftOutWhy.get(n))
               .join("; "),
         });
         return undefined;
      }
      return { columns, columnsLeftOut };
   }

   /**
    * A source this model reaches only as a join: its declaration, as
    * the package model holding it compiled it, when one of this model's
    * sources joins it.
    */
   /**
    * The author's declaration a binding re-roots, as this model reaches it:
    * a node it holds, one it reaches only as a join, or a declared ancestor
    * (`declared`, the named sources built on it): a source this model
    * reaches only as the declared base of one it names, across a file it
    * does not import (Malloy imports are not transitive, and record no edge
    * for an extension of a table-backed source, so this model's compile
    * holds no node for it). Its declaration, as the package model holding it
    * compiled it, read by the declared-base walk
    * ({@link keptAncestorChainOrDeclared}). Re-rooting it in its own file is
    * what serves the sources this model names over it from its table.
    */
   private authorNode(
      authorIDs: readonly string[],
      map: SourceMap,
   ): {
      node: { sourceID: string; def: unknown } | undefined;
      declared?: readonly string[];
   } {
      const held =
         authorIDs.map((id) => map.node(id)).find((n) => n !== undefined) ??
         this.joinedDeclaration(authorIDs, map);
      if (held) return { node: held };
      if (!this.declarationOf) return { node: undefined };
      const reach = this.declaredAncestorReach(map);
      const id = authorIDs.find((a) => reach.has(a));
      const node = id ? detachedNode(this.declarationOf(id)) : undefined;
      return node && id
         ? { node, declared: reach.get(id) ?? [] }
         : { node: undefined };
   }

   /**
    * Every source of the package that what a query reads is built on
    * ({@link sourcesBuiltOn}), whether or not a copy is compiled.
    */
   sourcesBuiltOn(reads: QueryReads, authorModel: unknown): Set<string> {
      return sourcesBuiltOn(reads, {
         map: SourceMap.of(authorModel),
         fileText: authorFileText(
            compiledTextReader(authorModel, this.packagePath),
         ),
         elsewhere: this.declarationOf,
      });
   }

   private declaredReachMemo = new WeakMap<SourceMap, Map<string, string[]>>();
   private ancestorReachMemo = new WeakMap<SourceMap, Map<string, string[]>>();

   /**
    * The declared ancestors this model holds no node for, of every source it
    * names, across files: each with the named sources built on it.
    */
   declaredAncestorReach(map: SourceMap): Map<string, string[]> {
      const memo = this.declaredReachMemo.get(map);
      if (memo) return memo;
      const reach = new Map(
         [...this.ancestorReach(map)].filter(([id]) => !map.node(id)),
      );
      this.declaredReachMemo.set(map, reach);
      return reach;
   }

   /**
    * The author's files as they were read, by URL. The version keeps the texts,
    * so each file is read once, and never the reader, which holds the model.
    */
   private authorFileText(): (url: string) => string | undefined {
      const facts = this.host.facts();
      return authorFileText(
         compiledTextReader(
            this.host.modelDef(),
            this.packagePath,
            facts?.get(COMPILED_TEXTS),
         ),
         facts?.getOrMake(AUTHOR_TEXTS, () => new Map()),
      );
   }

   /**
    * The ancestors of every source this model names, across files, held or
    * not: each with the named sources built on it.
    */
   private ancestorReach(map: SourceMap): Map<string, string[]> {
      const memo = this.ancestorReachMemo.get(map);
      if (memo) return memo;
      const reach = new Map<string, string[]>();
      const fileText = this.authorFileText();
      for (const node of map.nodes()) {
         if (node.name === undefined) continue;
         const url = (node.def as { location?: { url?: unknown } }).location
            ?.url;
         if (typeof url !== "string") continue;
         const add = (sourceID: string) =>
            reach.set(sourceID, [
               ...(reach.get(sourceID) ?? []),
               node.sourceID,
            ]);
         const chainOf = (sourceID: string, at: string) =>
            keptAncestorChainOrDeclared(
               map,
               sourceID,
               at,
               fileText,
               this.declarationOf,
            );
         const chain = chainOf(node.sourceID, url);
         for (const a of chain) add(a.sourceID);
         // The source the chain's first query stage reads (`d is q -> { … }`),
         // and the ancestors of it this model holds: what `d` reads of `q`
         // is `d`'s own fields, which the copy's compile of `d` is proven to
         // carry. A held `q`'s held ancestors only; a `q` it holds no node
         // for, with its own, below.
         const owner = chain.at(-1) ?? { sourceID: node.sourceID, url };
         const ownerNode = map.node(owner.sourceID);
         const stage = ownerNode?.base;
         const read =
            stage?.hop === "query" && stage.sourceID !== undefined
               ? map.node(stage.sourceID)
               : undefined;
         const readURL = (read?.def as { location?: { url?: unknown } })
            ?.location?.url;
         if (read && typeof readURL === "string") {
            add(read.sourceID);
            for (const a of chainOf(read.sourceID, readURL)) {
               if (map.node(a.sourceID)) add(a.sourceID);
            }
         } else if (stage?.hop === "query") {
            // A stage over an inline extension (`d is q extend { … } -> { … }`)
            // names no source: the held sources that extension is built on.
            if (stage.sourceID === undefined) {
               for (const id of map.chainOf(stage.def)) {
                  if (map.node(id)) add(id);
               }
            }
            // A source the stage reads that this model holds no node for
            // (an import of an import), by the stage's edge or, over an
            // inline extension, which records none, by the declaration's
            // text: it and its declared ancestors, read as `d`'s base, so
            // the copy re-roots them in their own files.
            const declared =
               stage.sourceID ??
               declaredStageBase(
                  map,
                  ownerNode?.def,
                  owner.url,
                  fileText,
                  this.declarationOf,
               );
            const declaredURL =
               declared !== undefined && !map.node(declared)
                  ? (
                       this.declarationOf?.(declared) as
                          | { location?: { url?: unknown } }
                          | undefined
                    )?.location?.url
                  : undefined;
            if (declared !== undefined && typeof declaredURL === "string") {
               add(declared);
               for (const a of chainOf(declared, declaredURL)) {
                  if (!map.node(a.sourceID)) add(a.sourceID);
               }
            }
         }
      }
      this.ancestorReachMemo.set(map, reach);
      return reach;
   }

   private joinedDeclaration(
      authorIDs: readonly string[],
      map: SourceMap,
   ): { sourceID: string; def: unknown } | undefined {
      for (const sourceID of authorIDs) {
         if (
            !map.nodes().some((n) => joinedDefinitionOf(n.def, sourceID)) ||
            !this.declarationOf
         ) {
            continue;
         }
         const def = this.declarationOf(sourceID);
         if (def) return { sourceID, def };
      }
      return undefined;
   }

   /**
    * The trailing `extend` runs of a `#(materialize)` source's ancestors, in
    * its own file or the files it imports, root first
    * ({@link keptAncestorChainOrDeclared}, confirmed against each file's
    * text), which its re-root keeps ahead of its own blocks. Kept
    * for an extension table, whose table holds every one of their rows
    * and stored columns, so it loses no measure, join or view any of them
    * declares; and for one whose bases declare a measure, view or join it
    * inherits, which the re-root would otherwise lose. Undefined when
    * the source is neither, or no such ancestor is on the walk: a source with
    * none keeps only its own blocks. A base's given-reading
    * `where:` or dimension is never left out of a build (it refuses the
    * source at plan), so no block is kept to re-apply one.
    */
   private keptBlocksFor(
      reroot: Reroot & { sourceID: string },
      map: SourceMap,
      fileText: (url: string) => string | undefined,
   ): { blocks: string; imports: string[] } | undefined {
      const plan = this.materializePlans[reroot.sourceID];
      if (!plan) return undefined;
      // Across files: an extension in a file that imports its base's file
      // keeps that base's blocks too, so it is re-rooted on its own table
      // rather than left reading its base's.
      const confirmed = confirmedAncestors(
         fileText,
         reroot.url,
         reroot.range,
         keptAncestorChainOrDeclared(
            map,
            reroot.sourceID,
            reroot.url,
            fileText,
            this.declarationOf,
         ),
      );
      const needed =
         confirmed.some(
            (a) =>
               this.materializePlans[a.sourceID] !== undefined ||
               // A `#@ persist` parent its table was built over.
               a.sourceID === plan.buildsOver?.sourceID,
         ) ||
         // A base the re-root replaces declares a measure, view or join
         // the source inherits; only its block, written again over the
         // table, keeps it (else the source is not carried, call 2).
         confirmed.some((a) =>
            declaresBlocks(
               map.node(a.sourceID)?.def ?? this.declarationOf?.(a.sourceID),
            ),
         );
      if (!needed) return undefined;
      return {
         blocks: confirmed
            .flatMap((a) => (a.runText ? [a.runText] : []))
            .reverse()
            .join(" "),
         imports: [...new Set(confirmed.flatMap((a) => a.imports ?? []))],
      };
   }

   /**
    * The `sourceID`s the queried source's own `%{}` embeds read, for the
    * path report (sql_embed_reads.ts). Here so the query path reads it
    * through the served copy it already holds, not by importing the module.
    */
   ownSqlEmbedReach(struct: unknown, modelDef: unknown): ReadonlySet<string> {
      return ownSqlEmbedReach(struct, modelDef);
   }

   /**
    * `candidates` without each one whose re-root a `.sql()` source's `%{}`
    * cannot read (sql_embed_reads.ts): a bare `%{ x }` of it. Each is left
    * as written, alone, with its reason, so the rest of the copy still
    * compiles. Read over every file the copy compiles: the model and each
    * file it imports, which compiles whole, whatever the import names.
    */
   private withoutConflictingSqlEmbeds<
      C extends { binding: Binding; reroot: AuthorReroot },
   >(candidates: C[], map: SourceMap, problems: ServedCopyProblem[]): C[] {
      const modelDef = this.host.modelDef();
      const reads = sqlEmbedReads([
         modelDef,
         ...importedFileURLs(modelDef).map((url) =>
            this.host.siblingModelDef?.(url),
         ),
      ]);
      if (reads.length === 0) return candidates;
      const rerootedIDs = new Set(candidates.map((c) => c.reroot.sourceID));
      // A `.sql()` source re-rooted itself, or built on one that is, is
      // replaced by a table in the copy: its text is not compiled.
      const rerooted = (sqlSourceID: string): boolean => {
         const node = map.node(sqlSourceID);
         const chain = node ? map.chainOf(node.def) : [sqlSourceID];
         return chain.some((id) => rerootedIDs.has(id));
      };
      return candidates.filter((c) => {
         const conflicts = conflictingSqlEmbeds(
            reads,
            c.reroot.sourceID,
            rerooted,
         );
         if (conflicts.length === 0) return true;
         problems.push({
            sourceName: c.reroot.sourceName,
            sourceID: c.reroot.sourceID,
            reason: "sql_embed_bare",
            detail: [
               ...new Set(
                  conflicts.map(
                     (read) => `\`${read.via}\` on \`${read.connection}\``,
                  ),
               ),
            ].join(", "),
         });
         return false;
      });
   }

   /**
    * Each binding this model can re-root, with its re-root
    * ({@link rerootFor}), less the sources that read a re-rooted source by
    * name and so stay as written. `throughBase` names those; `withoutKept`
    * maps an extension table's re-root to its fallback without its
    * ancestors' kept blocks.
    */
   private rerootCandidates(
      bindings: readonly Binding[],
      map: SourceMap,
      fileText: (url: string) => string | undefined,
      problems: ServedCopyProblem[],
      lane: number,
      /** {@link rerootFor}'s `restatesStageZoned`: true for a query's compile. */
      restatesStageZoned = false,
   ): {
      candidates: { binding: Binding; reroot: AuthorReroot }[];
      throughBase: NonNullable<Compiled["throughBase"]>[number][];
      withoutKept: Map<
         { binding: Binding; reroot: AuthorReroot },
         { binding: Binding; reroot: AuthorReroot } | undefined
      >;
   } {
      let candidates: {
         binding: Binding;
         reroot: AuthorReroot;
      }[] = [];
      const reservedNames = modelFieldNames(map);
      for (const binding of bindings) {
         const reroot = this.rerootFor(
            binding,
            map,
            problems,
            reservedNames,
            lane,
            restatesStageZoned,
         );
         if (reroot) {
            candidates.push({
               binding,
               reroot: reroot as AuthorReroot,
            });
         }
      }
      candidates = this.withoutConflictingSqlEmbeds(candidates, map, problems);
      // An extension of a re-rooted source reads it by name already, and
      // re-rooting the extension too would replace the base it inherits its
      // parent's fields from. Leave it as written, unless it is an extension
      // table: a `#(materialize)` source with its own table, whose
      // re-root keeps its ancestors' blocks in its file (`keptBlocks`), so it
      // loses nothing it inherits from them.
      // The chain comes from the source map; the declaration's own text,
      // `<name> is <base> extend …`, answers too, for a chain the compiled
      // model does not record.
      const rerootedIDs = new Set(candidates.map((c) => c.reroot.sourceID));
      const rerootedNames = new Set(candidates.map((c) => c.reroot.sourceName));
      const throughBase: NonNullable<Compiled["throughBase"]>[number][] = [];
      // Only through refinements (`extend`, rename): a query-shaped source
      // (`child is base -> { … }`) starts rows of its own, which its own table
      // holds, so it is re-rooted on that table even when its base is too.
      const refinesRerootedSource = (sourceID: string): boolean =>
         map
            .refinementChain(sourceID)
            .slice(1)
            .some((id) => rerootedIDs.has(id));
      const readsRerootedBase = (c: (typeof candidates)[number]) => {
         const node = map.node(c.reroot.sourceID);
         const chain = node ? map.chainOf(node.def) : [];
         const text = fileText(c.reroot.url);
         const base =
            text === undefined
               ? undefined
               : declaredBaseName(text, c.reroot.range);
         const reads =
            refinesRerootedSource(c.reroot.sourceID) ||
            (base !== undefined && rerootedNames.has(base));
         if (reads) {
            throughBase.push({
               sourceID: c.reroot.sourceID,
               sourceName: c.reroot.sourceName,
               chain: chain.slice(1),
               ...(base !== undefined ? { baseName: base } : {}),
            });
         }
         return reads;
      };
      // An extension table that does not compile over its kept blocks falls
      // back to the extension as written when it reads a
      // re-rooted base, else re-rooted with its own blocks only.
      const withoutKept = new Map<
         (typeof candidates)[number],
         (typeof candidates)[number] | undefined
      >();
      candidates = candidates.flatMap((c) => {
         const kept = this.keptBlocksFor(c.reroot, map, (u) => fileText(u));
         const reads = readsRerootedBase(c);
         if (kept === undefined) return reads ? [] : [c];
         const extension = {
            ...c,
            reroot: {
               ...c.reroot,
               keptBlocks: kept.blocks,
               ...(kept.imports.length > 0
                  ? { keptImports: kept.imports }
                  : {}),
            },
         };
         withoutKept.set(extension, reads ? undefined : c);
         return [extension];
      });
      return { candidates, throughBase, withoutKept };
   }

   /** The copy over `bindings`. */
   private async compile(
      key: string,
      generation: number,
      bindings: Binding[],
      lane = 0,
      /** The pin's time, which a remembered failure is held against. */
      asOf = 0,
   ): Promise<Compiled> {
      try {
         return await this.compileOver(key, generation, bindings, lane, asOf);
      } catch (error) {
         // A failure the passes did not catch is the copy failing to compile,
         // recorded so a verdict judges it (every source answers live) rather
         // than reading it pending forever. It may be transient, so the next
         // request compiles again, and a verdict read does once the backoff
         // has passed.
         this.logCopyFailed(error);
         const failed: Compiled = {
            key,
            generation,
            over: bindings,
            lane,
            rerooted: [],
            escaped: true,
            problems: [
               {
                  reason: "compile_failed",
                  detail:
                     error instanceof Error ? error.message : String(error),
               },
            ],
         };
         setTimeout(() => {
            failed.retryDue = true;
         }, ESCAPED_FAILURE_RETRY_MS).unref?.();
         return failed;
      }
   }

   private async compileOver(
      key: string,
      generation: number,
      bindings: Binding[],
      lane: number,
      asOf: number,
   ): Promise<Compiled> {
      const over = bindings;
      const problems: ServedCopyProblem[] = [];
      // No table to re-root on: the copy is the author's model, so there is
      // nothing to read or compile.
      if (!this.packagePath || !this.packageConfig || bindings.length === 0) {
         return {
            key,
            generation,
            over,
            lane,
            rerooted: [],
            problems,
         };
      }
      const modelDef = this.host.modelDef();
      const map = SourceMap.of(modelDef);
      const authorText = this.authorFileText();
      // Each file whose extract targets the package's compile re-roots, as
      // that compile reads it: the copy starts from it, so a target is
      // answered from its stored copy here too, never live.
      const extractRerooted = await this.extractRerootedFiles(
         this.packagePath,
         this.packageConfig,
      );
      const fileText = (u: string) =>
         extractRerooted.get(overlayKey(u)) ?? authorText(u);
      const prepared = this.rerootCandidates(
         bindings,
         map,
         authorText,
         problems,
         lane,
         true,
      );
      const { throughBase, withoutKept } = prepared;
      const state: CopyPassState = {
         asOf,
         candidates: prepared.candidates,
         withoutKept,
         inlinedKept: [],
         pairsDropped: [],
         problems,
      };
      // At most three passes per candidate: each pass either compiles with
      // every remaining source whole, or takes one step down a source's
      // ladder (its inlined joins kept as written, its kept blocks dropped,
      // the source dropped: see `contain`), or drops the sources it lost
      // fields on; and one more each that keeps every inlined join as written
      // and drops the pair tables.
      const maxPasses = 3 * state.candidates.length + 3;
      // A pass compiled inline is a full compile on the main thread: hand
      // the loop a turn between them, so a long ladder does not hold it
      // throughout.
      const yielder = createEventLoopYielder();
      for (let pass = 0; pass <= maxPasses; pass++) {
         if (pass > 0) await yielder.maybeYield();
         const copy = buildServedCopy(
            state.candidates.map((c) => c.reroot),
            fileText,
         );
         const refused = new Set(
            copy.refused.map((r) => `${r.url}\u0000${r.sourceName}`),
         );
         if (pass === 0) {
            problems.push(
               ...refusalProblems(copy.refused, state.candidates, throughBase),
            );
         }
         state.candidates = state.candidates.filter(
            (c) => !refused.has(`${c.reroot.url}\u0000${c.reroot.sourceName}`),
         );
         if (state.candidates.length === 0) {
            // Nothing left to compile: a pair table dropped was the only one.
            problems.push(...state.pairsDropped);
            problems.push(...baseDroppedProblems(throughBase, [], problems));
            return {
               key,
               generation,
               over,
               lane,
               rerooted: [],
               problems,
            };
         }
         const rerooted = state.candidates.map((c) => c.binding);
         const overlay = new Map([...extractRerooted, ...copy.files]);
         const config = servedCopyConfig(this.packageConfig);
         const load = this.passLoader(this.packagePath, config, rerooted);
         const loaded = await this.loadCopy(state, copy, overlay, load);
         if (loaded === "retry") continue;
         if (loaded === "failed") {
            return {
               key,
               generation,
               over,
               lane,
               rerooted: [],
               problems,
            };
         }
         const { materializer, servedDef, servedRuntime } = loaded;
         // Only a join of a source still re-rooted was kept for it.
         problems.push(
            ...state.inlinedKept.filter((p) =>
               state.candidates.some(
                  (c) => c.reroot.sourceName === p.sourceName,
               ),
            ),
         );
         state.inlinedKept = [];
         problems.push(...state.pairsDropped);
         state.pairsDropped = [];
         const servedMap = SourceMap.of(servedDef);
         if (
            rerootsLosing(state, copy, map, servedMap, this.ancestorReach(map))
         ) {
            continue;
         }
         return this.compiledCopy(state, {
            key,
            generation,
            over,
            lane,
            modelDef,
            servedMap,
            servedDef,
            servedRuntime,
            materializer,
            rerooted,
            throughBase,
         });
      }
      return {
         key,
         generation,
         over,
         lane,
         rerooted: [],
         problems,
      };
   }

   /**
    * The package files whose extract targets the package's compile re-roots,
    * each by its overlay key, with its re-rooted text.
    */
   private async extractRerootedFiles(
      packagePath: string,
      packageConfig: ModelConnectionInput,
   ): Promise<Map<string, string>> {
      const texts = await extractRerooterOf(packageConfig)?.rerootedTexts?.();
      if (!texts || texts.size === 0) return new Map();
      return rerootedOverlay(
         [
            COMPILE_ROOT,
            packagePath,
            await realpath(packagePath).catch(() => packagePath),
         ],
         texts,
      );
   }

   /**
    * How a pass's files are compiled into a model: on the host's other
    * thread when it takes them ({@link ServedCopyHost.compileElsewhere}),
    * else here, as `packagePath`'s model over them with `config`'s
    * connections and the copy's `virtualMap`, which a `.sql()` source's
    * `%{}` of a re-rooted source reads when its schema is fetched.
    */
   private passLoader(
      packagePath: string,
      config: MalloyConfig,
      /** The pass's re-roots. */
      rerooted: Binding[],
   ): CopyLoad {
      // A `.sql()` source's `%{ x -> … }` is expanded when the copy compiles
      // (its schema is fetched then), and a re-rooted `x` is a `virtual()`
      // source: its handle must resolve at compile time too.
      const virtualMap = buildVirtualMap(rerooted);
      const modelPath = this.host.modelPath();
      const answering = this.host.contractConfig?.(config);
      const compiler = packageFiles(
         packagePath,
         modelPath,
         answering ?? config,
      );
      return async (files) => {
         const offThread = compileStarted("served");
         let elsewhere: Awaited<ReturnType<CopyLoad>> | undefined;
         try {
            elsewhere = await this.host.compileElsewhere?.({
               packagePath,
               modelPath,
               config,
               files: keyedOverlay(files),
               virtualMap,
            });
         } catch (err) {
            offThread("worker", "failed");
            throw err;
         }
         if (elsewhere) {
            offThread("worker", "compiled");
            return elsewhere;
         }
         const inline = compileStarted("served");
         try {
            const { runtime, materializer } = await compiler.loadModel(files, {
               virtualMap,
            });
            const model = await materializer.getModel();
            inline("inline", "compiled");
            const def = modelDefOf(model as Parameters<typeof modelDefOf>[0]);
            // Queries run on the copy's own connections, as after a compile
            // on the load worker.
            if (answering) {
               const own = makeHydrationRuntime(packagePath, config);
               return {
                  materializer: own._loadModelFromModelDef(def as ModelDef),
                  def,
                  runtime: own,
               };
            }
            return {
               materializer,
               def,
               runtime: runtime as unknown as GraftRuntime,
            };
         } catch (err) {
            inline("inline", "failed");
            throw err;
         }
      };
   }

   /** The failure remembered for a copy's key, while it is held. */
   private knownFailure(
      key: string | undefined,
      asOf: number,
   ): { error: unknown } | undefined {
      const config = this.packageConfig;
      // A copy pinned at no time (a preview or dry run) neither reads nor
      // writes the memo: it has no clock to expire one against.
      if (
         key === undefined ||
         asOf <= 0 ||
         typeof config !== "object" ||
         !config
      ) {
         return undefined;
      }
      const byKey = knownRerootFailures.get(config);
      const known = byKey?.get(key);
      if (!known) return undefined;
      if (known.until <= asOf) {
         byKey!.delete(key);
         return undefined;
      }
      return known;
   }

   /** Remember that a copy's compile failed on a re-root's own text. */
   private rememberFailure(
      key: string | undefined,
      error: unknown,
      asOf: number,
   ): void {
      const config = this.packageConfig;
      if (
         key === undefined ||
         asOf <= 0 ||
         typeof config !== "object" ||
         !config
      ) {
         return;
      }
      let byKey = knownRerootFailures.get(config);
      if (!byKey) {
         byKey = new Map();
         knownRerootFailures.set(config, byKey);
      }
      // Oldest first out, so a package with many failing copies stays bounded.
      if (byKey.size >= REROOT_FAILURES_PER_CONFIG) {
         byKey.delete(byKey.keys().next().value!);
      }
      byKey.set(key, { error, until: asOf + REROOT_FAILURE_TTL_MS });
   }

   /**
    * Load one pass's copy. On a failure, take the step down the ladder it
    * calls for (a left-out column's source, containment, inlined joins
    * kept, pair tables or extension tables dropped) and ask for another pass (`retry`), or give the copy up
    * (`failed`, with the problem reported).
    */
   private async loadCopy(
      state: CopyPassState,
      copy: ServedCopyText,
      overlay: ReadonlyMap<string, string>,
      load: CopyLoad,
   ): Promise<LoadedCopy | "retry" | "failed"> {
      const { withoutKept, problems } = state;
      let materializer: ModelMaterializer;
      let servedDef: unknown;
      let servedRuntime: GraftRuntime;
      const failureKey = this.packagePath
         ? rerootFailureKey(
              this.packagePath,
              this.host.modelPath(),
              state.candidates.map((c) => c.binding),
              overlay,
           )
         : undefined;
      const known = this.knownFailure(failureKey, state.asOf);
      try {
         if (known) throw known.error;
         ({
            materializer,
            def: servedDef,
            runtime: servedRuntime,
         } = await load(overlay));
      } catch (err) {
         // A DuckLake catalog the worker lost (connection.ts reopens it)
         // is not the copy's text: neither contained to a source nor
         // remembered, or a failure recorded while the catalog reopens
         // would outlive the invalidation that reopen triggers. A compile
         // reports it as a `failed-to-fetch-table-schema` problem quoting the
         // typed error, which the check reads too.
         if (isDuckLakeCatalogUnavailable(err)) {
            problems.push({
               reason: "compile_failed",
               detail: err instanceof Error ? err.message : String(err),
            });
            this.logCopyFailed(err);
            return "failed";
         }
         if (withoutLeftOutColumn(state, copy, err)) return "retry";
         if (this.contain(state, copy, err, copy.files, !!known)) {
            if (!known) this.rememberFailure(failureKey, err, state.asOf);
            return "retry";
         }
         if (keepInlinedJoins(state, err)) return "retry";
         const detail = err instanceof Error ? err.message : String(err);
         if (withoutPairs(state, detail)) return "retry";
         if (withoutKept.size > 0) {
            // Try again without the extension tables' own re-roots,
            // reporting each, before giving up the whole copy.
            for (const c of withoutKept.keys()) {
               problems.push({
                  sourceName: c.reroot.sourceName,
                  reason: "compile_failed",
                  detail,
               });
            }
            state.candidates = state.candidates.flatMap((c) => {
               if (!withoutKept.has(c)) return [c];
               const fallback = withoutKept.get(c);
               return fallback ? [fallback] : [];
            });
            withoutKept.clear();
            return "retry";
         }
         problems.push({ reason: "compile_failed", detail });
         this.logCopyFailed(err);
         return "failed";
      }
      return { materializer, servedDef, servedRuntime };
   }

   /** Says once, for each reason, that the saved copy is not used. */
   private logCopyUnread(reason: string): void {
      if (this.saidUnread === reason) return;
      this.saidUnread = reason;
      const versionId = this.host.versionId?.();
      logger.warn(
         "The saved model over the stored tables could not be used; its materialized sources are not answered from their tables",
         {
            modelPath: this.host.modelPath(),
            ...(this.host.packageName && {
               packageName: this.host.packageName,
            }),
            ...(versionId && { versionId }),
            reason,
         },
      );
   }

   /**
    * The whole copy failed to compile, so every stored source of the model
    * answers live: the caller's warning (`compile_failed`) says so, and this
    * line gives the operator the package, version and the error's code.
    */
   private logCopyFailed(error: unknown): void {
      const versionId = this.host.versionId?.();
      logger[this.host.quiet ? "debug" : "warn"](
         "A served copy does not compile; its stored sources answer live",
         {
            modelPath: this.host.modelPath(),
            ...(this.host.packageName
               ? { packageName: this.host.packageName }
               : {}),
            ...(versionId ? { versionId } : {}),
            ...(error === EMBEDS_ALIKE
               ? { reason: EMBEDS_ALIKE }
               : { code: errorCodeOf(error) }),
         },
      );
   }

   /**
    * Containment (served_copy_containment.ts): a failure traced to one
    * re-root's own text costs that source alone. Its ladder: a source
    * that inlines join_ones keeps them as written first (the record is
    * the one text the copy writes over a join's place, as
    * keepInlinedJoins below, but for this source only); an extension
    * table falls back to its own blocks (or to as written); any other
    * source is dropped and answers live, with a coded warning. Each
    * step is one pass; the rest of the model compiles again.
    */
   private contain(
      state: CopyPassState,
      copy: ServedCopyText,
      error: unknown,
      files: ReadonlyMap<string, string>,
      /** The failure was remembered, not compiled now: warned of already. */
      remembered = false,
   ): boolean {
      const { withoutKept, problems } = state;
      const failing = new Map(
         failingReroots(error, files, copy.spans).map((f) => [
            rerootKey(f.url, f.sourceName),
            f,
         ]),
      );
      if (failing.size === 0) return false;
      const detail = error instanceof Error ? error.message : String(error);
      let changed = false;
      state.candidates = state.candidates.flatMap((c) => {
         const f = failing.get(rerootKey(c.reroot.url, c.reroot.sourceName));
         if (!f) return [c];
         changed = true;
         logger[this.host.quiet || remembered ? "debug" : "warn"](
            "A re-root does not compile in the served copy; that source alone steps back",
            {
               modelPath: this.host.modelPath(),
               sourceName: c.reroot.sourceName,
               // The compiler's message: without it the warning names the
               // source but not why, and only a patched build could say.
               detail,
            },
         );
         if (c.reroot.inlinedJoins?.length) {
            state.inlinedKept.push(
               ...c.reroot.inlinedJoins.map((j) => ({
                  sourceName: c.reroot.sourceName,
                  reason: "inline_join_kept" as const,
                  join: j.join,
                  detail,
               })),
            );
            const { inlinedJoins: _kept, ...reroot } = c.reroot;
            const next = { ...c, reroot };
            if (withoutKept.has(c)) {
               withoutKept.set(next, withoutKept.get(c));
               withoutKept.delete(c);
            }
            return [next];
         }
         problems.push({
            sourceName: c.reroot.sourceName,
            sourceID: c.reroot.sourceID,
            reason: c.reroot.pair ? "pair_not_compiled" : "reroot_not_compiled",
            detail,
         });
         if (withoutKept.has(c)) {
            const fallback = withoutKept.get(c);
            withoutKept.delete(c);
            return fallback ? [fallback] : [];
         }
         return [];
      });
      return changed;
   }

   /**
    * The compiled copy, once every source still re-rooted compiles and keeps
    * what the author's has: its re-rooted tables, what each answer checks of
    * them, and the sources it declines (opted out, or flagged by the
    * classification checks).
    */
   private compiledCopy(state: CopyPassState, built: BuiltCopy): Compiled {
      const { candidates, problems } = state;
      const { key, generation, over, lane, modelDef, servedMap } = built;
      const { servedDef, servedRuntime, materializer } = built;
      const { rerooted, throughBase } = built;
      // Each record that stands for a join (an inlined join_one, a pair
      // table's join_many) gets the joined fields' notes, before any query
      // compiles against the copy, so a query that returns one returns
      // live's column (checkRecordJoins declines one that still does not).
      carryJoinedAnnotationsByName(servedDef, modelDef);
      // Every declaration the model reaches, imported ones included.
      const optOutIDs = new Set<string>();
      for (const node of servedMap.nodes()) {
         if (optsOutOfPersist(node.def as DerivedSourceDef)) {
            optOutIDs.add(node.sourceID);
         }
      }
      const unsafeIDs = classificationCeiling(
         this.host.modelPath(),
         modelDef,
         servedDef,
         servedMap,
         problems,
      );
      problems.push(...baseDroppedProblems(throughBase, candidates, problems));
      const compiled: Compiled = {
         key,
         generation,
         over,
         lane,
         // The zone each table was built in, read from the author's model:
         // a re-root replaces a source's base with its stored table, which
         // drops a zone it inherits from that base.
         authorModelDef: modelDef,
         builtZones: new Map(
            candidates.map((c) => [
               c.reroot.sourceID,
               chainZoneOf(SourceMap.of(modelDef), c.reroot.authorDef),
            ]),
         ),
         parameterized: new Map(
            candidates
               .filter(
                  (c) => Object.keys(parametersOf(c.reroot.authorDef)).length,
               )
               .map((c) => [
                  c.binding.tablePath,
                  {
                     sourceID: c.reroot.sourceID,
                     authorDef: c.reroot.authorDef,
                  },
               ]),
         ),
         // An inlined join's columns are the joined source's fields as the
         // build computed them, in its time zone, and a pair table's child
         // columns too: read only as records, so any read in another zone is
         // declined, as one of a table whose rows depend on the zone is.
         computedTables: new Set(
            candidates
               .filter(
                  (c) =>
                     c.reroot.zonedRows === true ||
                     (c.reroot.inlinedJoins ?? []).length > 0 ||
                     (c.reroot.pair?.childStoredDimensions ?? []).length > 0,
               )
               .map((c) => c.binding.tablePath),
         ),
         // A stored computed dimension of the source's own, unless the probe
         // compiler found it the same in every zone, holds the value
         // the build computed in the source's zone; a restated timestamp
         // truncation is truncated again at read. Each is declined only
         // where a query reads it in another zone (`checkZonedColumns`).
         zonedColumns: new Map(
            candidates
               .map(
                  (c) =>
                     [
                        c.reroot.sourceID,
                        new Set([
                           ...(c.reroot.zonedDimensions ?? []),
                           ...(c.reroot.restatedTruncations ?? []),
                        ]),
                     ] as const,
               )
               .filter(([, names]) => names.size > 0),
         ),
         zonedLeftOut: new Map(
            candidates
               .filter((c) => c.reroot.zonedLeftOut?.length)
               .map((c) => [c.reroot.sourceID, new Set(c.reroot.zonedLeftOut)]),
         ),
         stageZonedTruncations: new Map(
            candidates.flatMap((c) => {
               const s = c.reroot.stageZonedTruncations;
               return s
                  ? [
                       [
                          c.reroot.sourceID,
                          { zone: s.zone, names: new Set(s.names) },
                       ] as const,
                    ]
                  : [];
            }),
         ),
         joinedTruncations: new Map(
            candidates.flatMap((c) =>
               c.reroot.joinedTruncations
                  ? [[c.reroot.sourceID, c.reroot.joinedTruncations] as const]
                  : [],
            ),
         ),
         leftOutTables: new Set(
            candidates
               .filter((c) => (c.reroot.columnsLeftOut ?? []).length > 0)
               .map((c) => c.binding.tablePath),
         ),
         leftOutColumns: new Map(
            candidates
               .filter((c) => (c.reroot.columnsLeftOut ?? []).length > 0)
               .map((c) => [c.reroot.sourceID, c.reroot.columnsLeftOut!]),
         ),
         leftOutWhy: new Map(
            candidates
               .filter((c) => c.reroot.leftOutWhy !== undefined)
               .map((c) => [c.reroot.sourceID, c.reroot.leftOutWhy!]),
         ),
         inlinedJoins: new Map(
            candidates
               .filter((c) => c.reroot.inlinedJoins?.length)
               .map((c) => [
                  c.binding.tablePath,
                  new Map(
                     (c.reroot.inlinedJoins ?? []).map((j) => [
                        j.join,
                        new Set(j.annotatedFields),
                     ]),
                  ),
               ]),
         ),
         materializer,
         modelDef: servedDef,
         runtime: servedRuntime,
         optOutIDs,
         unsafeIDs,
         rerooted,
         rerootedSourceIDs: rerootedSourceIDsOf(candidates, throughBase),
         ...(throughBase.length > 0 ? { throughBase } : {}),
         problems,
         pairs: candidates.flatMap((c) =>
            c.reroot.pair
               ? [
                    {
                       sourceID: c.reroot.sourceID,
                       tablePath: c.binding.tablePath,
                       pair: flatPairOf(c.reroot.pair),
                       ...(c.reroot.pair.block
                          ? {
                               blocks: blockPaths(
                                  this.materializePlans[c.reroot.sourceID],
                               ),
                            }
                          : {}),
                       annotatedChildFields: new Set(
                          c.reroot.pair.annotatedFields,
                       ),
                    },
                 ]
               : [],
         ),
      };
      compiled.sourceDeclines = this.sourceDeclinesOf(compiled);
      return compiled;
   }

   /**
    * The declines that depend only on the source a query runs on and this
    * compile, for each source the copy names: a gate it cannot graft, an
    * opted-out or unsafe source on its chain, a zone it computes in that
    * differs from the author's. Recorded at the copy's compile, so a query
    * on a named source looks its declines up; only one on a source written
    * inline (`orders extend { … }`) walks.
    */
   private sourceDeclinesOf(
      compiled: Compiled,
   ): ReadonlyMap<string, SourceDeclines> {
      const out = new Map<string, SourceDeclines>();
      const contents = (compiled.modelDef as ModelDef | undefined)?.contents;
      for (const name of Object.keys(contents ?? {})) {
         const struct = resolveStructRefSource<{ as?: string; name?: string }>(
            name,
            compiled.modelDef as never,
         );
         if (struct === undefined) continue;
         out.set(name, this.declinesFor(compiled, name));
      }
      return out;
   }

   /** {@link sourceDeclinesOf} for the source `structRef` names: the walk. */
   private declinesFor(compiled: Compiled, structRef: unknown): SourceDeclines {
      const struct = resolveStructRefSource<{ as?: string; name?: string }>(
         structRef,
         compiled.modelDef as never,
      );
      const name = struct?.as ?? struct?.name;
      const graft =
         this.mayHaveRowLevelGates(compiled) &&
         name !== undefined &&
         this.gateCannotGraft(compiled, name)
            ? GATE_GRAFT_DECLINE
            : undefined;
      const optOut = readsOptOuts(compiled)
         ? optOutDeclineOf(compiled, structRef)
         : undefined;
      const zone =
         compiled.authorModelDef !== undefined &&
         sourceZoneDiffers(compiled, structRef)
            ? SOURCE_ZONE_DECLINE
            : undefined;
      return {
         ...(graft ? { graft } : {}),
         ...(optOut ? { optOut } : {}),
         ...(zone ? { zone } : {}),
      };
   }
}

/** The decline for a row-level gate the copy cannot graft (checkGateGraft). */
const GATE_GRAFT_DECLINE: SourceDecline = {
   reason:
      "a row-level gate on the queried source was declared on a source the served copy re-roots, so it cannot be grafted here",
   code: "served_copy_not_served",
};

/** How deep {@link sourceIDsReadThrough} follows joins of joins. */
const JOIN_DEPTH_LIMIT = 8;

/**
 * The `sourceID`s a query on `struct` can read, each with the join path it is
 * reached through: "" for `struct` and every source it derives from
 * ({@link SourceMap.chainOf}), `a` or `a.b` for a join's (and what it derives
 * from). The first path found for an id is kept.
 */
export function sourceIDsReadThrough(
   struct: unknown,
   modelDef: unknown,
): Map<string, string> {
   const map = SourceMap.of(modelDef);
   const out = new Map<string, string>();
   const walk = (def: unknown, path: string, depth: number) => {
      for (const id of map.chainOf(def)) {
         if (!out.has(id)) out.set(id, path);
      }
      if (depth >= JOIN_DEPTH_LIMIT) return;
      const fields = (def as { fields?: unknown } | undefined)?.fields;
      if (!Array.isArray(fields)) return;
      for (const f of fields as {
         join?: unknown;
         as?: string;
         name?: string;
      }[]) {
         if (f?.join === undefined) continue;
         const name = fieldNameOf(f);
         if (!name) continue;
         walk(f, path ? `${path}.${name}` : name, depth + 1);
      }
   };
   walk(struct, "", 0);
   return out;
}

/**
 * The caller's detail and the tables of a query whose compile on the copy
 * failed for a stored column a re-root leaves out of its table's type;
 * undefined when the failure is not that. With `readIDs` (the sources the
 * query reads, by {@link sourceIDsReadThrough}), only those sources' tables
 * are named, a joined one's column by its join path; another source in the
 * same model that leaves out a column of the same name is not. When none of
 * them leaves the column out, or `readIDs` is unknown, every table that does
 * is named.
 */
export function columnLeftOutDecline(
   compiled: Pick<Compiled, "leftOutColumns" | "leftOutWhy" | "rerooted">,
   error: unknown,
   queryString: string,
   readIDs?: ReadonlyMap<string, string>,
): { detail: string; tableIds: string[] } | undefined {
   const storedLeftOut = new Set(
      [...(compiled.leftOutColumns?.values() ?? [])].flatMap((n) => [...n]),
   );
   if (
      storedLeftOut.size === 0 ||
      !readsMissingName(storedLeftOut, error, queryString)
   ) {
      return undefined;
   }
   // The names the compile could not find, where it says.
   const missing = new Set(
      [
         ...String(error instanceof Error ? error.message : error).matchAll(
            /'([^']+)' is not defined/g,
         ),
      ].map((m) => m[1]),
   );
   const read = [...storedLeftOut].filter((n) => missing.has(n));
   const named = read.length > 0 ? read : [...storedLeftOut];
   // The tables whose re-root leaves one of those columns out: those the
   // query reads, when it is known which, and any of them leaves one out.
   const leaving = [...(compiled.leftOutColumns ?? [])]
      .filter(([, names]) => names.some((n) => named.includes(n)))
      .map(([sourceID]) => sourceID);
   const scoped = readIDs ? leaving.filter((id) => readIDs.has(id)) : [];
   const sourceIDs = new Set(scoped.length > 0 ? scoped : leaving);
   const pathOf = (id: string) => (scoped.length > 0 ? readIDs?.get(id) : "");
   const tableIds = compiled.rerooted
      .filter((b) => b.sourceIDs?.some((id) => sourceIDs.has(id)))
      .map((b) => b.virtualHandle);
   // Each column named with why a table leaves it out (its declared and
   // stored types, or that the table lacks it): each distinct reason of the
   // tables that leave it out, a joined source's column by its join path.
   const why = [
      ...new Set(
         named.flatMap((c) => {
            const reasons = [...sourceIDs].flatMap((id) => {
               const phrase = compiled.leftOutWhy?.get(id)?.get(c);
               if (phrase === undefined) return [];
               const path = pathOf(id);
               const own = `column \`${c}\``;
               return [
                  path && phrase.startsWith(own)
                     ? `column \`${path}.${c}\`${phrase.slice(own.length)}`
                     : phrase,
               ];
            });
            // Every re-root records why for each column it leaves out; one
            // that did not is never named, as it may be hidden.
            return reasons.length > 0
               ? reasons
               : [noCastPhrase("a stored column")];
         }),
      ),
   ];
   return {
      detail: `the stored table cannot answer with live's columns: ${why.join("; ")}`,
      tableIds,
   };
}

/**
 * The load-time classification checks, run on the served copy's own compile:
 * the compile that answers a query. A re-root that changed what a source
 * exposes or how a field is classified (a stored column that lost its
 * field's class, say) would show here as a `#(carries)` leak or an
 * unclassified field the compile of record does not have; such a source is
 * never served from the copy (the bind guard's `classificationNotKept`), and
 * a `classification_not_kept` problem names each finding. A fail-closed
 * backstop: Publisher's re-roots keep every class, so nothing reaches it
 * unless one stops doing so. Returns those sources' `sourceID`s.
 */
export function classificationCeiling(
   modelPath: string,
   recordDef: unknown,
   servedDef: unknown,
   servedMap: SourceMap,
   problems: ServedCopyProblem[],
): Set<string> {
   const unsafe = new Set<string>();
   const added = classificationNotKept(
      classificationFindingsBySource(modelPath, recordDef as ModelDef),
      classificationFindingsBySource(modelPath, servedDef as ModelDef),
   );
   for (const [source, { leaks, coverage }] of added) {
      const id = servedMap.sourceIDOf(source);
      if (id) unsafe.add(id);
      problems.push({
         sourceName: source,
         reason: "classification_not_kept",
         leaks,
         coverage,
      });
   }
   return unsafe;
}

/** Every field name any source in the model declares. */
function modelFieldNames(map: SourceMap): string[] {
   const names = new Set<string>();
   for (const node of map.nodes()) {
      for (const n of fieldNames(node.def)) names.add(n);
   }
   return [...names];
}

/**
 * Whether a compiled source declares (or inherits) a measure, a view or a
 * join: what a re-root that replaces it as a base would lose unless it keeps
 * its blocks.
 */
function declaresBlocks(def: unknown): boolean {
   const fields = (def as { fields?: unknown[] } | undefined)?.fields ?? [];
   return fields.some((f) => {
      const x = f as { type?: unknown; expressionType?: unknown };
      return (
         x.type === "turtle" ||
         (typeof x === "object" && x !== null && "join" in x) ||
         (typeof x.expressionType === "string" && x.expressionType !== "scalar")
      );
   });
}

/**
 * Whether `node` is declared by refinement (`extend` or rename), through
 * refinements that carry no filter and no gate of their own, of a named
 * query (`query: q is base -> { … }`, then `x is q extend { … }`): its
 * stored table holds that query's output, as a `->` declaration's does, so
 * it is re-rooted on its table with its own `extend` run kept, by the same
 * rules. The text of its declaration names the query, not a `->`, so the
 * re-root's text reading alone does not see it query-shaped. A `->`
 * declaration answers true too, which changes nothing for it.
 */
// A given read in an intermediate refinement (`y is q extend { where: org_id
// = $ORG }`) is a filter, so this answers false for it; one read elsewhere
// (a dimension) is not this flag's to catch: the plan refuses a table built
// over a given (`reads_given`, `inherited_where_with_given`), and the served
// copy's field check drops a re-root that loses a field (`fields_not_carried`).
function refinesNamedQuery(
   node:
      | { base?: { hop: string; sourceID?: string; def?: unknown } }
      | undefined,
   map: SourceMap,
): boolean {
   let at = node;
   for (let hops = 0; at && hops < 64; hops++) {
      const base = at.base;
      if (!base) return false;
      if (base.hop === "query") return true;
      // A refinement between it and the query applies a filter or gate its
      // table (the query's rows) does not hold: as written.
      if (!refinesUnfilteredBase(at, map)) return false;
      at = base.sourceID === undefined ? undefined : map.node(base.sourceID);
   }
   return false;
}

/**
 * Whether `node` is declared by refinement (`extend` or rename) of a base
 * whose compiled chain carries no filter and no row-level gate, so its
 * stored table (its root's rows) re-rooted with its own `extend` run kept
 * answers exactly as the source: nothing the base applies is lost.
 */
export function refinesUnfilteredBase(
   node: { base?: { hop: string; def?: unknown } } | undefined,
   map: SourceMap,
): boolean {
   const base = node?.base;
   if (!base || (base.hop !== "extends" && base.hop !== "rename")) {
      return false;
   }
   const def = base.def as { filterList?: unknown[] } | undefined;
   if (!def || (def.filterList?.length ?? 0) > 0) return false;
   try {
      return (
         collectEntryPointGates(def as never, map.model() as never).length === 0
      );
   } catch {
      return false;
   }
}

/**
 * A query result's shape: its fields' names, nested results' fields in
 * place, in order. Two compiles of one query that agree on it return the
 * same columns.
 */
/**
 * The top-level field names of one result shape ({@link resultShapeOf}) the
 * other lacks: `live`'s names not in `served`. Empty when either does not
 * parse.
 */
function namesLacking(live: string, served: string): string[] {
   const names = (shape: string): string[] | undefined => {
      try {
         const parsed: unknown = JSON.parse(shape);
         if (!Array.isArray(parsed)) return undefined;
         return parsed.flatMap((f) =>
            typeof f === "string"
               ? [f]
               : f !== null && typeof f === "object"
                 ? Object.keys(f)
                 : [],
         );
      } catch {
         return undefined;
      }
   };
   const had = names(served);
   if (had === undefined) return [];
   return (names(live) ?? []).filter((n) => !had.includes(n));
}

export function resultShapeOf(prepared: { resultExplore: unknown }): string {
   type Field = {
      name: string;
      isExploreField?: () => boolean;
      allFields?: Field[];
   };
   const shape = (fields: readonly Field[]): unknown[] =>
      fields.map((f) =>
         f.isExploreField?.() === true
            ? { [f.name]: shape(f.allFields ?? []) }
            : f.name,
      );
   return JSON.stringify(
      shape((prepared.resultExplore as { allFields: Field[] }).allFields),
   );
}

/**
 * A stored list or struct column's declaration in the shape live answers its
 * field in (`storedMalloyTypeFor`), or undefined when none reads it back as
 * live does: a field live types as `sql native` (a Postgres composite type,
 * stored by DuckDB as a STRUCT), or one holding such a leaf or a `bigint`
 * number live keeps every digit of. A list or record live answers, stored as
 * a scalar (its text, say), is fitted the same way, so it is left out rather
 * than declared as that scalar. Any other column, or one whose field is not
 * known here, keeps the stored type's own declaration.
 */
function nestedDeclarationOf(
   storedType: string,
   field: unknown,
   keepsBigIntegers: boolean,
): string | undefined {
   const declared = storedMalloyType(storedType);
   if (declared === undefined) return undefined;
   const liveType = (field as { type?: unknown } | undefined)?.type;
   const nested =
      declared.startsWith("{") ||
      declared.endsWith("[]") ||
      liveType === "array" ||
      liveType === "record";
   if (!nested || field === undefined) return declared;
   return storedMalloyTypeFor(storedType, field, keepsBigIntegers);
}

/**
 * A query-shaped source's output names: each field its query outputs, by the
 * name it has before its `extend` renames it (`name`, beside `as`). A
 * dimension the `extend` computes (`e`) is none.
 */
/** Whether a stale binding stores a source on `chain` (the queried source's). */
export function staleOnChain(
   stale: readonly Binding[],
   chain: readonly string[],
): boolean {
   const ids = new Set(chain);
   return stale.some((b) => (b.sourceIDs ?? []).some((id) => ids.has(id)));
}

/**
 * The re-root's timestamp truncations, which it restates over the stored
 * value (`d is d__stored.day`) and so truncates again in the zone the reading
 * query runs in: the identity only in the zone the build truncated it in. A
 * query-shaped source with a zone (set in its query, on itself, or inherited
 * from the base its query runs on, `ev_ny -> { … }`) reads in another zone
 * than it was built in (its query's stage zone ends with the
 * query, and its own applies only at read, not to the query that built the
 * table). With `restatesStageZoned`, when its query's stages computed in one
 * zone ({@link ownStageZone}), each such column stays, restated
 * (`stageZoned`), and a query reads one only where it truncates it again in
 * that zone (`checkZonedColumns`): `DATE_TRUNC` of a value already truncated
 * in a zone, in that zone, is that value. Otherwise each is left out
 * (`leftOut`) and a query reading it answers live. One that may pass through a
 * truncation a joined source's query cut is held to that query's zone as well
 * (`joinedTruncations`), and with no read checks is left out. A source with no zone
 * keeps its columns (`restated`), built in the source's own zone, and a
 * query that reads one in another zone is declined (`checkZonedColumns`).
 * A truncation inside a nest is none of these: it is stored whole, in its
 * array, and read back as it is, so it needs no zone.
 */
function zonedTruncations(
   columns: readonly ServedColumn[],
   def: unknown,
   fieldsByName: ReadonlyMap<string, unknown>,
   /** The zone the source's chain sets, which its query's stage inherits. */
   chainZone?: string,
   restatesStageZoned = false,
): {
   columns: ServedColumn[];
   leftOut: string[];
   restated: string[];
   stageZoned?: { zone: string | undefined; names: string[] };
   /** Those of `leftOut` cut in a joined source's query. */
   joined?: ReadonlySet<string>;
   /** Those kept, restated, that a joined source's query cut. */
   joinedTruncations?: JoinedTruncations[];
} {
   const truncation = (c: ServedColumn) => {
      const type = (fieldsByName.get(c.name) as { type?: unknown } | undefined)
         ?.type;
      return (
         c.timeframe !== undefined &&
         TIMEFRAMES.has(c.timeframe) &&
         !c.castTo &&
         (type === "timestamp" || type === "timestamptz")
      );
   };
   const truncated = columns.filter(truncation).map((c) => c.name);
   const own = ownZonedTruncations(
      truncated,
      def,
      chainZone,
      restatesStageZoned,
   );
   // Its query may pass through a truncation a joined source's query cut.
   const passesJoined =
      (def as { query?: unknown } | undefined)?.query !== undefined &&
      joinsZonedQuery(def);
   if (!restatesStageZoned) {
      const joined = new Set(
         truncated.filter((name) => readsZonedJoin(name, fieldsByName)),
      );
      const out = new Set([
         ...own.leftOut,
         ...joined,
         ...(passesJoined ? truncated : []),
      ]);
      return {
         columns: columns.filter((c) => !out.has(c.name)),
         leftOut: [...out],
         restated: own.restated.filter((name) => !out.has(name)),
         joined,
      };
   }
   const kept = truncated.filter((name) => !own.leftOut.includes(name));
   const { query } = (def ?? {}) as { query?: unknown };
   const joinedTruncations = kept.flatMap((name): JoinedTruncations[] => {
      const cut = cutZonesOf(def, [name], null);
      if (cut.length > 0) return [{ names: [name], cutIn: oneZone(cut) }];
      return query !== undefined && anyTimezone(query)
         ? [{ names: [name], cutIn: dayCutZone(def) }]
         : [];
   });
   return {
      columns: columns.filter((c) => !own.leftOut.includes(c.name)),
      ...own,
      ...(joinedTruncations.length > 0 ? { joinedTruncations } : {}),
   };
}

/**
 * {@link zonedTruncations} by the zone of the source's own query alone,
 * whatever a source it joins cut: what each truncation's reader is held to
 * first.
 */
function ownZonedTruncations(
   truncated: string[],
   def: unknown,
   chainZone: string | undefined,
   restatesStageZoned: boolean,
): {
   leftOut: string[];
   restated: string[];
   stageZoned?: { zone: string | undefined; names: string[] };
} {
   const queryShaped = (def as { query?: unknown } | undefined)?.query;
   if (
      queryShaped === undefined ||
      (!(queryTimezoneOf(def) ?? chainZone) && !overZonedQuery(def))
   ) {
      return { leftOut: [], restated: truncated };
   }
   const stage = restatesStageZoned ? ownStageZone(def) : undefined;
   if (stage === undefined) return { leftOut: truncated, restated: [] };
   return {
      leftOut: [],
      restated: [],
      ...(truncated.length > 0
         ? { stageZoned: { zone: stage.zone, names: truncated } }
         : {}),
   };
}

/**
 * Whether the field `name` reads, itself or through the source's other
 * fields, a join to a source whose own query sets a zone
 * ({@link holdsZonedQuery}).
 */
function readsZonedJoin(
   name: string,
   fieldsByName: ReadonlyMap<string, unknown>,
   seen = new Set<string>(),
): boolean {
   if (seen.has(name)) return false;
   seen.add(name);
   const field = fieldsByName.get(name) as
      | { e?: unknown; join?: unknown }
      | undefined;
   if (field?.join !== undefined) return holdsZonedQuery(field);
   return (
      field?.e !== undefined &&
      fieldPathsIn(field.e).some(
         ([first]) =>
            first !== undefined && readsZonedJoin(first, fieldsByName, seen),
      )
   );
}

/** Per compile, as caller text sees it under the rule in force. */
const callerCompiles = new WeakMap<Compiled, Compiled>();

/**
 * `compiled` with its models as caller text sees them (surface_view.ts), and
 * the declines it recorded by source name kept only for names that text can
 * name: a name it declares itself is never read as the model's.
 */
function callerCompiled(compiled: Compiled): Compiled {
   if (!currentSurfaceRule()) return compiled;
   const known = callerCompiles.get(compiled);
   if (known) return known;
   const modelDef = callerModelDef(compiled.modelDef as ModelDef | undefined);
   const authorModelDef = callerModelDef(
      compiled.authorModelDef as ModelDef | undefined,
   );
   let viewed = compiled;
   if (
      modelDef !== compiled.modelDef ||
      authorModelDef !== compiled.authorModelDef
   ) {
      const named = (name: string) =>
         modelDef === undefined || Object.hasOwn(modelDef.contents, name);
      viewed = {
         ...compiled,
         modelDef,
         authorModelDef,
         ...(compiled.sourceDeclines
            ? {
                 sourceDeclines: new Map(
                    [...compiled.sourceDeclines].filter(([name]) =>
                       named(name),
                    ),
                 ),
              }
            : {}),
      };
   }
   callerCompiles.set(compiled, viewed);
   return viewed;
}
