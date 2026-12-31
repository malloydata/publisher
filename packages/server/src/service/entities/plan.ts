// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The heavy half of the entities extraction: everything about a compiled
 * model file that does not depend on which of its sources the query route
 * runs. The package-load worker runs it right after each compile, so a load
 * spends none of it on the main thread; the main thread runs it only for a
 * file the worker left (`extract.ts`). Either way it is this one function.
 *
 * What does depend on the query route is left to `resolveModelEntities` in
 * `extract.ts`: which sources are advertised as queryable, and the descents
 * that depend on that (see `BoundaryDescents`). Under a query boundary, the
 * plan takes those descents provisionally and guards what it finds below
 * them; without one, it leaves them untaken and says which it left.
 *
 * A plan crosses the worker boundary by structured clone, so it holds plain
 * data only. It records no metrics: the main thread records them as it
 * resolves the plan, once per file it serves.
 */

import "../core/native_type_names";
import "../core/annotations/tag_copies";
import { compileFactsNow } from "../model/compile_facts";
import { pathToFileURL } from "node:url";
import {
   type InfoConnection,
   type LookupConnection,
   Malloy,
   type Model,
   type PreparedQuery,
} from "@malloydata/malloy";
import {
   assertAtMostOneRequiredFilterPerIndexedDimension,
   assertNoRequiredParametersOnIndexedDimension,
   collectDimIndexCandidates,
   DimIndexRejectionError,
   type DimIndexCandidate,
   type DimIndexRejectionReason,
   type Refuse,
   givenTypeMap,
   makeDimIndexLookupKey,
} from "./dim_index_discovery";
import {
   buildFingerprintQuery,
   type DimIndexFingerprintInputs,
} from "./dim_index_entity_id";
import type { RecordedBuildIds } from "../materialization/domain/index_upstreams";
import { preparedQueryView } from "../model/ir/prepared_query";
import {
   type PersistDigests,
   persistDigests,
   recordBuildIds,
} from "./index_reach_record";
import { errMessage, packageURLReader } from "../../utils";
import {
   BoundaryDescents,
   type QueryabilityGuard,
   splitSourcePath,
} from "./explore_walk";
import type { Given, SourceInfo } from "./internal_types";
import { withModelTextCache } from "./model_text";
import {
   type ExploreMetadataPlan,
   type GuardedEntity,
   sourceExtraction,
   RequiredFilterMissingDimensionError,
   RequiredFilterNonPublicDimensionError,
} from "./source_extraction";
import { serializeExploreToSourceInfo } from "./source_info_serializer";

/** A compiled `.malloy` file of the package. */
export interface CompiledEntitiesModelFile {
   /** Package-relative path, `/`-separated. */
   relativePath: string;
   /** Absolute path on disk; its `file://` URL is the model's URL. */
   absolutePath: string;
   model: Model;
   /** The text the model compiled from. */
   text: string;
}

/** An annotation the extraction left out because an index cannot honor it. */
export interface EntitiesFinding {
   modelPath: string;
   message: string;
   /** A short code for the kind of annotation, for the load's warning and metric. */
   reason: string;
}

/** A value found below a provisional descent holds only where its guard does. */
interface Guarded<T> {
   value: T;
   guard?: QueryabilityGuard;
}

/** An `#(index)` dimension whose fingerprint query did not compile. */
interface FingerprintFailure {
   sourceName: string;
   fieldName: string;
   error: string;
   /** See {@link ranOut}. */
   ranOut?: true;
}

/**
 * Whether the machine stopped the work, for want of stack or memory: the same
 * file may pass elsewhere.
 */
const ranOut = (error: unknown) =>
   error instanceof RangeError ? { ranOut: true as const } : {};

/**
 * One model file's entities, planned before which of its sources the query
 * route runs is known. `failed` is a file the server could not extract.
 */
export type ModelEntitiesPlan =
   | {
        status: "planned";
        relativePath: string;
        /** The package root the plan's paths were resolved against. */
        packageRoot: string;
        /**
         * Whether descents that depend on queryability were taken
         * provisionally. Otherwise they were left untaken, and `untaken` names
         * them by `(root, target)`.
         */
        provisional: boolean;
        untaken: [string, string][];
        /** The model's own givens, whether or not any source carries them. */
        givens: Given[];
        sourceInfos: SourceInfo[];
        /** Per top-level source, in model order. */
        metadata: ExploreMetadataPlan[];
        entities: GuardedEntity[];
        findings: Guarded<EntitiesFinding>[];
        fingerprintFailures: Guarded<FingerprintFailure>[];
        /** Wall-clock ms the plan took. */
        durationMs: number;
        /**
         * Of {@link durationMs}, the ms spent recording each fingerprint's
         * build IDs (`index_reach_record.ts`).
         */
        indexReachMs: number;
     }
   | {
        status: "failed";
        relativePath: string;
        packageRoot: string;
        error: string;
        /** See {@link ranOut}. */
        ranOut?: true;
     };

interface PlanModelEntitiesOptions {
   /** Absolute path of the package root. */
   packageRoot: string;
   /**
    * Connections the `#(index)` fingerprint queries compile against. They read
    * the compiled model's schemas, so a compile asks a connection for its
    * dialect and nothing else.
    */
   connections: LookupConnection<InfoConnection>;
   /** Take the descents that depend on queryability provisionally (see `BoundaryDescents`). */
   provisional: boolean;
   /**
    * The texts the compile read, by absolute path, so a field's code is sliced
    * from the revision its range describes, never read again. Without it the
    * plan reads through the caller's `withModelTextCache`.
    */
   texts?: ReadonlyMap<string, string>;
}

/**
 * Plan a compiled file's entities: its fields, the facts about each of its
 * sources, and the schema of each source, without its sources' queryability.
 * Never throws: a failure is the plan's `failed` status.
 */
export async function planModelFileEntities(
   file: CompiledEntitiesModelFile,
   options: PlanModelEntitiesOptions,
): Promise<ModelEntitiesPlan> {
   const run = () => planOrFail(file, options);
   return options.texts
      ? withModelTextCache(run, options.texts, options.packageRoot)
      : run();
}

async function planOrFail(
   file: CompiledEntitiesModelFile,
   options: PlanModelEntitiesOptions,
): Promise<ModelEntitiesPlan> {
   try {
      return await plan(file, options);
   } catch (error) {
      return {
         status: "failed",
         relativePath: file.relativePath,
         packageRoot: options.packageRoot,
         error: errMessage(error),
         ...ranOut(error),
      };
   }
}

async function plan(
   file: CompiledEntitiesModelFile,
   options: PlanModelEntitiesOptions,
): Promise<ModelEntitiesPlan> {
   const started = performance.now();
   const { packageRoot } = options;
   const compiledModel = file.model;
   const explores = compiledModel.explores;
   const source = file.text;
   const modelUrl = pathToFileURL(file.absolutePath);
   const boundary = new BoundaryDescents(options.provisional);

   // Every annotation the index refuses, so the load names them all.
   const findings: Guarded<EntitiesFinding>[] = [];
   const refuse: Refuse = (error, guard) => {
      const value: EntitiesFinding = {
         modelPath: file.relativePath,
         message: errMessage(error),
         reason: findingReason(error),
      };
      findings.push(guard ? { value, guard } : { value });
   };
   const modelGivens = sourceExtraction.extractGivensFromModel(compiledModel);
   const modelAuthorize = sourceExtraction.extractAuthorizeFromModel(
      compiledModel,
      file.relativePath,
   );
   const metadata = sourceExtraction.planMetadataFromExplores(
      explores,
      file.relativePath,
      modelUrl.href,
      modelGivens,
      modelAuthorize,
      source,
      packageRoot,
      refuse,
      boundary,
   );

   // The `#(index)`-tagged dimensions. A non-public tagged field is skipped,
   // never refused: an inherited tag internalized via `internal: *` cannot be
   // removed in Malloy.
   const candidates = collectDimIndexCandidates(
      explores,
      givenTypeMap(modelGivens),
      sourceExtraction.joinDescent(
         explores,
         file.relativePath,
         packageRoot,
         source,
         boundary,
      ),
   );
   const { fingerprints, failures, indexReachMs } =
      await buildDimIndexFingerprintLookup({
         compiledModel,
         candidates,
         connections: options.connections,
         modelFilePath: file.relativePath,
         packageRoot,
         refuse,
      });

   const entities = sourceExtraction.planEntitiesFromExplores(
      explores,
      file.relativePath,
      packageRoot,
      source,
      fingerprints,
      boundary,
   );
   return {
      status: "planned",
      relativePath: file.relativePath,
      packageRoot,
      provisional: boundary.provisional,
      untaken: boundary.untaken,
      givens: modelGivens,
      sourceInfos: explores.map(serializeExploreToSourceInfo),
      metadata,
      entities,
      findings,
      fingerprintFailures: failures,
      durationMs: performance.now() - started,
      indexReachMs,
   };
}

/**
 * Why an index cannot honor an annotation: the reason a finding's
 * `entities-…` code is made from. `unknown` is an index finding of a kind
 * this server does not classify.
 */
type EntitiesFindingReason =
   | DimIndexRejectionReason
   | "required_filter_missing_dimension"
   | "required_filter_non_public_dimension"
   | "unknown";

/** The reason code of an annotation an index cannot honor. */
function findingReason(error: Error): EntitiesFindingReason {
   if (error instanceof DimIndexRejectionError) return error.reason;
   if (error instanceof RequiredFilterMissingDimensionError)
      return "required_filter_missing_dimension";
   if (error instanceof RequiredFilterNonPublicDimensionError)
      return "required_filter_non_public_dimension";
   return "unknown";
}

/**
 * The definitional fingerprint of every `#(index)`-tagged dimension, keyed
 * `${sourceName}::${fieldName}`: the SHA-256 of the SQL its canonical
 * fingerprint query compiles to, plus its required-filter set. Two versions of
 * a package that compile a dimension to the same SQL report the same
 * fingerprint, which is what lets a host reuse the dimension's index across
 * them.
 *
 * The query compiles against the model as loaded, before any materialization
 * manifest is bound, so the fingerprint names the dimension's logical
 * definition and not the table that serves it today.
 *
 * A fragment that fails to compile is left out, and reported in `failures`:
 * that dimension reports no fingerprint.
 *
 * Each fingerprint also carries the build IDs its query compiles through
 * (`recordedBuildIds`), recorded by a second compile of the same prepared
 * query after its SQL is hashed, so the fingerprint never depends on it.
 */
async function buildDimIndexFingerprintLookup(args: {
   compiledModel: Model;
   candidates: DimIndexCandidate[];
   connections: LookupConnection<InfoConnection>;
   modelFilePath: string;
   packageRoot: string;
   refuse: Refuse;
}): Promise<{
   fingerprints: Map<string, DimIndexFingerprintInputs>;
   failures: Guarded<FingerprintFailure>[];
   indexReachMs: number;
}> {
   const fingerprints = new Map<string, DimIndexFingerprintInputs>();
   const failures: Guarded<FingerprintFailure>[] = [];
   const { candidates } = args;
   let indexReachMs = 0;
   if (candidates.length === 0) return { fingerprints, failures, indexReachMs };
   // Read once per file, on the first fingerprint that compiles.
   let digests: Promise<PersistDigests> | undefined;
   // One recording per query: dimensions that compile one fragment share it.
   const recorded = new Map<string, RecordedBuildIds>();

   // Build the model's QueryModel once: a compile that only adds a query
   // shares it, rather than building one per fingerprint. It is a function
   // of the model alone, so the SQL is the same either way.
   try {
      void args.compiledModel.queryModel;
   } catch {
      // Each compile below builds its own.
   }
   const urlReader = packageURLReader(args.packageRoot);
   for (const candidate of candidates) {
      try {
         assertAtMostOneRequiredFilterPerIndexedDimension(
            [candidate],
            args.modelFilePath,
         );
         assertNoRequiredParametersOnIndexedDimension(
            [candidate],
            args.modelFilePath,
         );
      } catch (error) {
         if (!(error instanceof DimIndexRejectionError)) throw error;
         args.refuse(error, candidate.guard);
         continue;
      }
      // A dotted candidate source (`analytics.order_items`) is not a runnable
      // source: compile against the runnable root with a join-qualified field
      // path, as the index queries it.
      const { rootSourceName, joinPath } = splitSourcePath(
         candidate.sourceName,
      );
      const dimensionPath = joinPath
         ? `${joinPath}.${candidate.fieldName}`
         : candidate.fieldName;
      const fragment = buildFingerprintQuery(
         rootSourceName,
         dimensionPath,
         candidate.requiredFilterDimensions.filter(
            (column) => !candidate.gateDimensions.includes(column),
         ),
         candidate.gateDimensions,
      );
      let sqlFingerprint: string;
      let prepared: PreparedQuery;
      try {
         const queryModel = await Malloy.compile({
            urlReader,
            connections: args.connections,
            source: fragment,
            model: args.compiledModel,
         });
         prepared = queryModel.preparedQuery;
         // Extraction runs before any manifest is bound, so this SQL names the
         // source's own tables, never materialized ones that churn.
         // The fingerprint is the SQL's digest; an inspection never holds the
         // SQL itself.
         sqlFingerprint = compileFactsNow(prepared).sqlDigest;
      } catch (err) {
         const value: FingerprintFailure = {
            sourceName: candidate.sourceName,
            fieldName: candidate.fieldName,
            error: errMessage(err),
            ...ranOut(err),
         };
         failures.push(
            candidate.guard ? { value, guard: candidate.guard } : { value },
         );
         continue;
      }
      const reachStarted = performance.now();
      let reach = recorded.get(fragment);
      if (!reach) {
         reach = await recordReach(prepared, () => {
            digests ??= readDigests(prepared, args.connections);
            return digests;
         });
         recorded.set(fragment, reach);
      }
      indexReachMs += performance.now() - reachStarted;
      fingerprints.set(
         makeDimIndexLookupKey(candidate.sourceName, candidate.fieldName),
         {
            sqlFingerprint,
            requiredFilterDimensions: candidate.requiredFilterDimensions,
            ...(reach && { recordedBuildIds: reach }),
         },
      );
   }
   return { fingerprints, failures, indexReachMs };
}

/** The persist digests of the model `prepared` compiled against. */
async function readDigests(
   prepared: PreparedQuery,
   connections: LookupConnection<InfoConnection>,
): Promise<PersistDigests> {
   const modelDef = preparedQueryView(prepared).modelDef;
   if (!modelDef) return { unknown: "unresolved_root" };
   return persistDigests(modelDef, connections);
}

/** One fingerprint's recorded lookups. Never throws. */
async function recordReach(
   prepared: PreparedQuery,
   digests: () => Promise<PersistDigests>,
): Promise<RecordedBuildIds> {
   try {
      const read = await digests();
      if ("unknown" in read) return read;
      return recordBuildIds(prepared, read.digests);
   } catch {
      return { unknown: "threw" };
   }
}
