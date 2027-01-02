// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds (docs/extracts.md, "Building a generation",
 * "Incremental extracts"): each instruction a run checked
 * (`ExtractBuildOrder`) writes one generation into its destination's
 * `destinationSchema`, and reports its manifest entry, or its failure
 * (extract_build_errors.ts).
 *
 * - **Full** (`<address>__g<N>`): the extract query's rows, written once
 *   (`CREATE TABLE`, never replaced) in one transaction that claims the
 *   generation (extract_catalog.ts). An origin that is a passthrough
 *   warehouse is read through the build session's passthrough
 *   (`buildGeneration`), with its exact read (extract_origin_read.ts).
 *   A chained extract (its origin is DuckLake: it reads the package's own
 *   extracts) is computed in the destination's session, from the upstream
 *   generations this run wrote or the host echoed, each read at its own
 *   tagged snapshot.
 * - **Incremental**: a delta committed onto the base's table
 *   (extract_delta.ts).
 *
 * A failure writes nothing: a transaction that does not commit leaves no
 * table and no snapshot. What serves then depends on who binds the run's
 * manifest: under a host's run, whose manifest keeps naming the previous
 * generation, it keeps serving; a standalone run's manifest has no entry
 * for the failed extract, so once the run commits the extract awaits a
 * build. One refused for an input keeps its previous entry there too.
 *
 * Effects: destination and warehouse SQL through build-scoped sessions.
 */

import {
   extractTargetOf,
   type RunTargets,
   type TargetCheckpoint,
} from "./target_checkpoints";
import type { Connection } from "@malloydata/malloy";
import {
   mergeQueryMetadata,
   type QueryMetadata,
} from "../../connections/query_metadata";
import { layerDeclaredQueryMetadata } from "./run_plan";
import {
   connectionMetadataLayers,
   type BuildQueryMetadata,
} from "./build_query_tag";
import { randomUUID } from "node:crypto";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { connectionTypeOf } from "../../connections/connection_type";
import type { ExtractPlaces } from "../../extracts/extract_places";
import { renameIdentifiers } from "../../extracts/extract_rename";
import { boundCatalogReads } from "../../connections/managed_catalog_scope";
import {
   chainedDataAsOf,
   extractManifestEntry,
   extractsInBuildOrder,
   generationTable,
   readsUpstream,
   type EchoedGeneration,
   type ExtractBuildOrder,
   type ExtractBuildOutcome,
   type PlannedExtract,
} from "../domain/extract_generation";
import { taggedSnapshots } from "../domain/extract_snapshots";
import {
   extractKey,
   storedKey,
   type MechanismBuilder,
   type WalkNode,
} from "./run_walk";
import type { ManifestEntry, SourceFailure } from "../domain/types";
import { refusedInputFields } from "./build_failure_class";
import { managedWriteConfigs } from "./managed_build";
import type { BuildEnvironment } from "./build_upstreams";
import {
   ExtractBuildRefusedError,
   ExtractOriginChangedBuildError,
   ExtractReseedError,
   extractFailureOf,
} from "./extract_build_errors";
import {
   afterCommitFailed,
   confirmedApart,
   ensureAddressHead,
   refuseWrittenGeneration,
   rowsOf,
   siteOf,
   type Site,
   confirmedWithRowCount,
   fullGenerationCommit,
   isHere,
   buildWatermark,
   withClaimCheck,
} from "./extract_catalog";
import { markRule } from "../domain/watermark";
import {
   commitDelta,
   confirmDelta,
   type CommittedDelta,
   type GenerationWritten,
} from "./extract_delta";
import {
   recordIncrementalStep,
   reportSourceBuilt,
   reportSourceFailed,
} from "./run_telemetry";
import { isPassthroughSourceType } from "../domain/source_connection_type";
import {
   originReadFor,
   plainRead,
   DESCRIBED_PASSTHROUGHS,
   refuseReservedOutputs,
   STAGED_ORIGINS,
   type ExtractOriginReads,
} from "./extract_origin_read";
import {
   buildStagedGeneration,
   describedColumns,
} from "./extract_staged_build";
import type { OriginDescribe } from "../host";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import type { OriginRowStream } from "./staged_origin_read";
import { enterSessionScope } from "../../sessions/scope";
import {
   buildGeneration,
   createTableAndDescribe,
   ducklakeSelect,
   issuePassthroughRead,
   withDestinationSession,
   type BuildSessionDeps,
} from "./materialization_build_session";

/** What an extract run needs of its environment. */
export interface ExtractBuildContext {
   /** The package the build is for, `<environment>/<package>`: the owner its tables are marked with. */
   owner: string;
   environment: Pick<
      BuildEnvironment,
      | "getApiConnection"
      | "getStorageDestination"
      | "listStorageDestinations"
      | "getEnvironmentPath"
   >;
   /**
    * The schemas managed connection `connection` reads (its `main` and its
    * `readableSchemas`), lower case: a chained build reads only those of
    * the catalog, besides the package's own extracts.
    */
   managedSchemas(connection: string): Promise<ReadonlySet<string>>;
   /**
    * The Malloy connection `name` the package's queries run on: an origin
    * with no passthrough is read through it (extract_staged_build.ts).
    * Absent: none is.
    */
   originConnection?(name: string): Promise<Connection>;
   /**
    * How an origin with no passthrough describes the query at build
    * (extract_staged_build.ts). Absent: no such origin is built.
    */
   describeOrigin?: OriginDescribe;
   /**
    * For an extract over stored tables (`PlannedExtract.storedUpstreams`):
    * its query routed over the stored tables of the run, and what it read
    * (materialization_service.ts). Throws `ExtractBuildRefusedError` when
    * no stored table answers it. Absent: no such extract is built.
    */
   storedRead?(order: ExtractBuildOrder): Promise<StoredRead>;
   /**
    * The first package-file pattern an extract reads whose files are not
    * the ones its address hashed (`MaterializationPackage.extractPackageFilesChanged`),
    * asked once its build has read them. Absent: nothing is checked.
    */
   packageFilesChanged?(planned: PlannedExtract): Promise<string | undefined>;
   /**
    * The first connection an extract reads that leads, or led since the run
    * started, to another database than its address names. Asked before its
    * build reads, and in its transaction before it claims the generation.
    * Absent: nothing is checked.
    */
   originChanged?(planned: PlannedExtract): Promise<string | undefined>;
   /**
    * Why `planned` is not built, as the run knows before its turn: an input
    * refused before the run claimed a table, or one that stopped the build of
    * a table it reads.
    */
   refusedBefore?(planned: PlannedExtract): Error | undefined;
   /**
    * Why `planned` may not read its inputs
    * (`MaterializationPackage.extractBuildRefusal`), if it may not. Asked
    * before its build, and in its transaction before it claims the generation.
    */
   refusedInput?(
      planned: PlannedExtract,
      compiled?: StoredRead["compiled"],
   ): Error | undefined | Promise<Error | undefined>;
   /**
    * Why nothing is built from the copy `upstream`, of an extract that one of
    * the run reads (`MaterializationPackage.extractUpstreamRefusal`), if so.
    */
   refusedUpstream?(
      upstream: Pick<EchoedGeneration, "target" | "table" | "snapshot">,
   ): Promise<Error | undefined>;
   /** Where the package's bound builds are (`MaterializationPackage.extractPlaces`). */
   places?: ExtractPlaces;
   signal?: AbortSignal;
   now?: () => Date;
   /** Test seam for the passthrough (`buildGeneration`). */
   deps?: BuildSessionDeps;
   /** Test seam for the origins' exact reads. */
   originReads?: ExtractOriginReads;
   /** Test seam for the staged reads' row streamers (`ORIGIN_STREAMS`). */
   originStreams?: ReadonlyMap<string, OriginRowStream>;
   /**
    * The run's query-metadata layers: each origin read carries the origin
    * connection's default and enforced metadata, the package's declared
    * bag, and the run's context naming the extract, as a stored build's
    * warehouse statements do. Absent: none is attached.
    */
   buildMetadata?: BuildQueryMetadata;
   /**
    * The run's record of each generation it writes (target_checkpoints.ts):
    * `building` before its write, `swapped` with its entry once written.
    * Absent: nothing is recorded.
    */
   targets?: RunTargets;
   /**
    * A standalone run: an incremental build that cannot extend its base
    * ({@link ExtractReseedError}) is built in full, in the same run, rather
    * than failed (a host reseeds its own).
    */
   reseedInRun?: boolean;
}

/** What an extract over stored tables reads: never its origin's raw rows. */
export interface StoredRead {
   /** Its query's SQL over the stored tables, on its origin connection. */
   sql: string;
   /** That query and its model, compiled: what the build reads besides them. */
   compiled?: {
      query: unknown;
      modelDef: unknown;
      /** The handles that name a table of the run in it. */
      tables?: ReadonlySet<string>;
   };
   /** Each stored table that SQL reads, with the instant its rows are as of. */
   upstreams: {
      sourceEntityId: string;
      physicalTableName: string;
      /** The build of it read: its entry's generation, counted at its address. */
      generation?: number;
      /** When that build finished; the build's name for an entry written before generations. */
      builtAt?: string;
      dataAsOf: string;
   }[];
   /**
    * Set where its stored tables do not give what its query gives live (a joined number
    * that a record does not hold exactly): the SQL is the live query's, as an extract
    * over no stored table is built.
    */
   isFromOrigin?: true;
}

/** One generation as this run wrote it, for the chained builds after it. */
type Written = EchoedGeneration & { dataAsOf: string };

/** An extract's node in the run's walk (run_walk.ts). */
export interface ExtractNode extends WalkNode {
   order: ExtractBuildOrder;
}

/**
 * The extract mechanism's builder (run_walk.ts): one node per order, each
 * after the extracts it reads (`upstreams`) and the stored tables its query
 * reads (`storedUpstreams`), so its stored read is of the table this run
 * built. A node whose upstream extract failed is refused; one whose stored
 * upstream failed is refused by its stored read (no table built in this
 * run).
 */
export function extractBuilder(
   orders: readonly ExtractBuildOrder[],
   context: ExtractBuildContext,
): MechanismBuilder<ExtractNode> {
   const entries: Record<string, ManifestEntry> = {};
   const failures: Record<string, SourceFailure> = {};
   const written = new Map<string, Written>();
   /** Each target that failed, with the refusal of an input where one stopped it. */
   const failed = new Map<string, Error | undefined>();
   const byPlanned = new Map(orders.map((o) => [o.planned, o]));
   const nodes: ExtractNode[] = extractsInBuildOrder([...byPlanned.keys()]).map(
      (planned) => ({
         keys: [extractKey(planned.target)],
         upstreams: [
            ...planned.upstreams.map(extractKey),
            ...(planned.storedUpstreams ?? []).map((u) =>
               storedKey(u.sourceID),
            ),
         ],
         order: byPlanned.get(planned)!,
      }),
   );
   const build = async (node: ExtractNode): Promise<void> => {
      let order = node.order;
      const planned = order.planned;
      // One that reads an upstream always builds in full, whatever its
      // order asked: a delta from its own mark misses an upstream row
      // restated, deleted or landed late below it (`readsUpstream`).
      if (planned.incremental && readsUpstream(planned)) {
         logger.info(
            "Extract reads an upstream, so it builds a full generation",
            {
               target: planned.target,
               address: planned.address,
               generation: order.generation,
               reason: "chained",
            },
         );
         if (order.mode === "incremental") order = asFullGeneration(order);
         order = { ...order, fullReason: "upstream_generation_skipped" };
      }
      // Counted as a stored table's steps are: a full generation of an
      // incremental extract when it is decided, a delta once it commits.
      if (planned.incremental && order.mode === "full") {
         // A host's full order says no why: it asked for one.
         recordIncrementalStep("seed", order.fullReason ?? "forced", "extract");
      }
      const target = planned.target.toLowerCase();
      const source = {
         kind: "extract",
         tier: "extract",
         sourceEntityId: planned.sourceEntityId,
         sourceName: planned.queryName,
         physicalTableName: order.table,
      } as const;
      const started = Date.now();
      let building = false;
      let checkpoint: TargetCheckpoint | undefined;
      try {
         const blockedBy = planned.upstreams.filter((u) => failed.has(u));
         const [blocked] = blockedBy;
         if (blocked) {
            const refusals = blockedBy.map((u) => failed.get(u));
            if (refusals[0] && refusals.every(Boolean)) throw refusals[0];
            throw new ExtractBuildRefusedError(
               `its upstream ${blocked} failed to build in this run`,
            );
         }
         const refusedBefore = context.refusedBefore?.(planned);
         if (refusedBefore) throw refusedBefore;
         await assertOriginHolds(order, context);
         // Over stored tables, it reads their tables, never the origin's raw
         // rows.
         const stored = (planned.storedUpstreams ?? []).length
            ? await storedReadOf(order, context)
            : undefined;
         const assertInputsHold = async () => {
            const refused = await context.refusedInput?.(
               planned,
               stored?.compiled,
            );
            if (refused) throw refused;
         };
         await assertInputsHold();
         let outcome: ExtractBuildOutcome;
         building = true;
         checkpoint = context.targets?.of(extractTargetOf(order));
         await checkpoint?.phase("building");
         // Its address hashes the package files it reads as the load read
         // them: a build that read them since an edit would write rows its
         // address does not name. Checked once the build has read them, in
         // its transaction before it claims the generation, so a refused
         // build writes and tags nothing. A reload hashes them again, and
         // builds at the address that names them.
         // Its limits: an edit undone while the build reads is not seen,
         // and an unchanged hash is trusted while a file's real path, inode,
         // change time, modification time and size hold, so a same-size
         // edit within one coarse timestamp tick can be missed.
         const checkFiles = async () => {
            const changed = await context.packageFilesChanged?.(planned);
            if (changed !== undefined) {
               throw new ExtractBuildRefusedError(
                  `the package file ${changed} it reads changed since the package loaded (or can no longer be read), so this generation was not written: its table's address names the file as the load read it. Reload the package, or retry if the files did not change`,
               );
            }
         };
         const build = (o: ExtractBuildOrder) =>
            withClaimCheck(
               async () => {
                  await assertOriginHolds(o, context);
                  await checkFiles();
                  await assertInputsHold();
               },
               () => buildOne(o, written, context, stored),
            );
         try {
            outcome = await build(order);
         } catch (error) {
            // A standalone run reseeds itself: the same generation, in full.
            if (
               !context.reseedInRun ||
               order.mode !== "incremental" ||
               !(error instanceof ExtractReseedError)
            ) {
               throw error;
            }
            // Never the error's text: it may quote stored values.
            logger.info(
               "Extract incremental build fell back to a full generation",
               {
                  target: planned.target,
                  address: planned.address,
                  generation: order.generation,
                  reason: error.reason,
               },
            );
            order = asFullGeneration(order);
            recordIncrementalStep("seed", reseedStepReason(error), "extract");
            // A full generation writes a table of its own, recorded before
            // its write as the first was.
            checkpoint = context.targets?.of(extractTargetOf(order));
            await checkpoint?.phase("building");
            outcome = await build(order);
         }
         if (planned.incremental && order.mode === "incremental") {
            recordIncrementalStep("delta", undefined, "extract");
         }
         const entry = extractManifestEntry(outcome);
         entries[planned.sourceEntityId] = entry;
         await recordWritten(checkpoint, entry, planned.sourceEntityId);
         reportSourceBuilt(
            source,
            {
               ...entry,
               refresh: order.mode === "incremental" ? "delta" : "full",
            },
            outcome.storedTable,
         );
         written.set(target, {
            target: planned.target,
            address: planned.address,
            generation: order.generation,
            table: order.table,
            snapshot: outcome.snapshot,
            ...(order.mode === "incremental" && order.base !== undefined
               ? { base: order.base }
               : {}),
            dataAsOf: outcome.dataAsOf,
         });
      } catch (error) {
         failed.set(
            target,
            refusedInputFields(error, planned.queryName)
               ? (error as Error)
               : undefined,
         );
         await checkpoint?.failed();
         const failure = failureOf(planned, order, error, context);
         failures[planned.sourceEntityId] = failure;
         reportSourceFailed(
            {
               ...source,
               method: order.mode === "incremental" ? "delta" : "full",
               ...(building ? { durationMs: Date.now() - started } : {}),
            },
            error,
            failure.retryable,
            context.signal?.aborted === true,
         );
      }
   };
   return {
      mechanism: "extract",
      nodes: () => nodes,
      build,
      built: () => Object.keys(entries).length,
      entries: () => entries,
      failures: () => failures,
   };
}

/** See {@link ExtractBuildContext.originChanged}. */
async function assertOriginHolds(
   { planned, generation }: ExtractBuildOrder,
   context: ExtractBuildContext,
): Promise<void> {
   const changed = await context.originChanged?.(planned);
   if (changed === undefined) return;
   throw new ExtractOriginChangedBuildError(
      changed,
      planned.address,
      generation,
   );
}

/**
 * A reseed's reason as the step counter names it, one vocabulary with a
 * stored table's: a merge key that is null or not unique is
 * `merge_key_not_unique` either way.
 */
function reseedStepReason(
   error: ExtractReseedError,
):
   | "head_mismatch"
   | "base_snapshot_missing"
   | "base_moved"
   | "merge_key_not_unique"
   | "shape_mismatch" {
   return error.reason === "merge_key_invalid"
      ? "merge_key_not_unique"
      : error.reason;
}

/**
 * Record an extract generation as written, with its entry
 * (target_checkpoints.ts). Never throws: the generation is written whatever
 * comes of the record.
 */
async function recordWritten(
   checkpoint: TargetCheckpoint | undefined,
   entry: ManifestEntry,
   sourceEntityId: string,
): Promise<void> {
   try {
      await checkpoint?.phase("swapped", { entry });
   } catch (err) {
      logger.warn(
         "Could not record a written extract generation on its run's targets",
         {
            sourceEntityId,
            code: errorCodeOf(err),
         },
      );
   }
}

/** `order` as a full generation of the same number: what a standalone run reseeds with. */
function asFullGeneration(order: ExtractBuildOrder): ExtractBuildOrder {
   const table = generationTable(order.planned.address, order.generation);
   return {
      instruction: {
         ...order.instruction,
         physicalTableName: table,
         generation: order.generation,
         extract: {},
      },
      planned: order.planned,
      generation: order.generation,
      mode: "full",
      table,
      upstreamEntries: order.upstreamEntries,
   };
}

/**
 * The `dataAsOf` of an extract built from `extracts` (the
 * upstream generations a chained build reads) and `stored` (the stored
 * tables a build over them reads): the oldest of every input of either kind,
 * so it is never younger than any rows it was built from; the run's start
 * (`now`) when it reads neither, from its origin. Undefined when an input's
 * instant does not parse.
 */
export function extractDataAsOf(
   extracts: readonly string[],
   stored: readonly string[],
   now: () => Date,
): string | undefined {
   const inputs = [...extracts, ...stored];
   return inputs.length > 0 ? chainedDataAsOf(inputs) : now().toISOString();
}

async function buildOne(
   order: ExtractBuildOrder,
   written: ReadonlyMap<string, Written>,
   context: ExtractBuildContext,
   stored: StoredRead | undefined,
): Promise<ExtractBuildOutcome> {
   const started = Date.now();
   const now = context.now ?? (() => new Date());
   const site: Site = {
      ...siteOf(order.planned.destination!.name, context.environment),
      ...(context.places ? { places: context.places } : {}),
   };
   const nonce = randomUUID();
   const chained = order.planned.upstreams.length > 0;
   const upstreams = chained ? upstreamsOf(order, written) : [];
   for (const upstream of upstreams) {
      const refused = await context.refusedUpstream?.(upstream);
      if (refused) throw refused;
   }
   await refuseWrittenGeneration(order, site, context.signal);
   await ensureAddressHead(order, site, context.signal);
   const dataAsOf = extractDataAsOf(
      upstreams.map((u) => u.dataAsOf ?? ""),
      stored?.upstreams.map((u) => u.dataAsOf) ?? [],
      now,
   );
   if (dataAsOf === undefined) {
      throw new ExtractBuildRefusedError(
         "an upstream it reads has no dataAsOf",
      );
   }
   const result = chained
      ? await buildChained(order, site, upstreams, nonce, context)
      : await buildFromOrigin(
           stored
              ? { ...order, planned: { ...order.planned, sql: stored.sql } }
              : order,
           site,
           nonce,
           context,
        );
   // The rule its recorded boundary follows, when it records one.
   const recorded = buildWatermark(order, now());
   return {
      order,
      dataAsOf,
      builtAt: now().toISOString(),
      snapshot: result.snapshot,
      ...(result.storedTable ? { storedTable: result.storedTable } : {}),
      ...(result.watermark !== undefined
         ? { watermark: result.watermark }
         : {}),
      ...(recorded ? { markRule: markRule(recorded.kind) } : {}),
      ...(chained
         ? {
              upstreams: upstreams.map((u) => ({
                 kind: "extract" as const,
                 target: u.target,
                 generation: u.generation,
              })),
           }
         : stored && !stored.isFromOrigin
           ? {
                upstreams: stored.upstreams.map((u) => ({
                   kind: "stored" as const,
                   sourceEntityId: u.sourceEntityId,
                   physicalTableName: u.physicalTableName,
                   ...(u.generation !== undefined
                      ? { generation: u.generation }
                      : {}),
                   ...(u.builtAt !== undefined ? { builtAt: u.builtAt } : {}),
                })),
             }
           : {}),
      schema: result.schema,
      rowCount: result.rowCount,
      ...(result.readBytes !== undefined
         ? { readBytes: result.readBytes }
         : {}),
      buildDurationMs: Date.now() - started,
   };
}

/**
 * What an extract over stored tables reads, or its refusal: its origin only where a
 * table could answer and does not give what live does ({@link StoredRead.isFromOrigin}).
 */
async function storedReadOf(
   order: ExtractBuildOrder,
   context: ExtractBuildContext,
): Promise<StoredRead> {
   if (!context.storedRead) {
      throw new ExtractBuildRefusedError(
         "it reads a stored table, and this build has none to read it from",
      );
   }
   const read = await context.storedRead(order);
   if (read.upstreams.length === 0 && !read.isFromOrigin) {
      throw new ExtractBuildRefusedError(
         "its query read no stored table, where it reads one: it is never built from the origin's raw rows",
      );
   }
   return read;
}

/** Each upstream generation a chained build reads: this run's, else the echoed. */
function upstreamsOf(
   order: ExtractBuildOrder,
   written: ReadonlyMap<string, Written>,
): EchoedGeneration[] {
   return order.planned.upstreams.map((target) => {
      const generation = written.get(target) ?? order.upstreamEntries[target];
      if (!generation) {
         throw new ExtractBuildRefusedError(
            `no generation of its upstream ${target} is built in this run or named in its instruction's extract.upstreams`,
         );
      }
      return generation;
   });
}

/**
 * Connection `name`'s configuration, or undefined when the environment does
 * not configure it (a package's DuckDB sandbox).
 */
function configuredConnection(
   context: ExtractBuildContext,
   name: string,
): ReturnType<BuildEnvironment["getApiConnection"]> | undefined {
   try {
      return context.environment.getApiConnection(name);
   } catch {
      return undefined;
   }
}

/** How `planned` failed, with the secrets of its connections redacted. */
function failureOf(
   planned: PlannedExtract,
   order: ExtractBuildOrder,
   error: unknown,
   context: ExtractBuildContext,
): SourceFailure {
   return extractFailureOf(order, error, configsOf(planned, context));
}

/** The settings of every connection whose secrets a failure of `planned` may quote. */
function configsOf(
   { originConnection, connection, destination }: PlannedExtract,
   context: ExtractBuildContext,
): unknown[] {
   const destinations = context.environment.listStorageDestinations?.() ?? [];
   const configs: unknown[] = [originConnection, connection].flatMap((name) => {
      const config = configuredConnection(context, name);
      return config ? managedWriteConfigs(config, destinations) : [];
   });
   if (destination) {
      try {
         configs.push(
            context.environment.getStorageDestination(destination.name),
         );
      } catch {
         // Removed since the run began: what it held is not known.
      }
   }
   return configs;
}

/** The query's columns as its passthrough origin describes them now. */
async function describedAtBuild(
   order: ExtractBuildOrder,
   context: ExtractBuildContext,
): Promise<ExtractDescribedColumn[]> {
   const { planned } = order;
   const connection = await context.originConnection?.(
      planned.originConnection,
   );
   if (!connection || !context.describeOrigin) {
      throw new ExtractBuildRefusedError(
         `its origin ${planned.originConnection} is described at build, which this run cannot`,
      );
   }
   return describedColumns(order, connection, context.describeOrigin);
}

/**
 * The query metadata `order`'s origin reads carry, layered as a query
 * against its source is (model.ts, `resolveQueryMetadata`): the origin
 * connection's default, then the declared bag (the package's, under its
 * file's `## query_metadata`, under its source's `#@ query_metadata`,
 * under its `#(extract)`'s own `query_metadata`, each winning property
 * by property), then the connection's enforced layer, then the run's
 * context naming the extract.
 * Fails open, as a stored build's does: a dropped property is logged,
 * never a failed build.
 */
function originQueryMetadata(
   order: ExtractBuildOrder,
   context: ExtractBuildContext,
): QueryMetadata | undefined {
   const meta = context.buildMetadata;
   if (!meta) return undefined;
   const { planned } = order;
   const layers = connectionMetadataLayers(
      context.environment,
      planned.originConnection,
   );
   const resolved = mergeQueryMetadata({
      connection: layers.default,
      enforced: layers.enforced,
      model: layerDeclaredQueryMetadata(
         meta.packageMaterialization?.queryMetadata,
         planned.modelQueryMetadata,
         planned.sourceQueryMetadata,
         planned.queryMetadata,
      ),
      context: { ...meta.context, source: planned.queryName },
   });
   if (resolved.drops.length > 0) {
      logger.warn("Dropped query-metadata properties for an extract build", {
         target: planned.target,
         drops: resolved.drops,
      });
   }
   return resolved.metadata;
}

/** A generation read from the extract query's origin. */
async function buildFromOrigin(
   order: ExtractBuildOrder,
   site: Site,
   nonce: string,
   context: ExtractBuildContext,
): Promise<GenerationWritten> {
   const { planned } = order;
   // A passthrough warehouse is read by its configuration alone; only
   // another origin is looked up as a Malloy connection.
   const config = configuredConnection(context, planned.originConnection);
   const type = config?.type ?? "";
   if (!isPassthroughSourceType(type)) {
      const connection = await context.originConnection?.(
         planned.originConnection,
      );
      const staged = connectionTypeOf(connection);
      if (!connection || !staged || !STAGED_ORIGINS.has(staged)) {
         throw new ExtractBuildRefusedError(
            `its origin ${planned.originConnection} is a ${staged ?? (type || "unknown")} connection, which no extract build reads`,
         );
      }
      if (!context.describeOrigin) {
         throw new ExtractBuildRefusedError(
            `its origin ${planned.originConnection} is described at build, which this run cannot`,
         );
      }
      const queryMetadata = originQueryMetadata(order, context);
      return buildStagedGeneration(
         order,
         site,
         { connection },
         staged,
         { nonce, owner: context.owner },
         context.describeOrigin,
         {
            ...(context.signal ? { signal: context.signal } : {}),
            ...(queryMetadata ? { queryMetadata } : {}),
            ...(context.originReads
               ? { originReads: context.originReads }
               : {}),
            ...(context.originStreams
               ? { streams: context.originStreams }
               : {}),
         },
      );
   }
   const origin = config!;
   refuseReservedOutputs(planned.columns.map((c) => c.name));
   const read = originReadFor(
      type,
      planned,
      context.originReads,
      DESCRIBED_PASSTHROUGHS.has(type)
         ? await describedAtBuild(order, context)
         : undefined,
   );
   // The passthrough's rows, as the read stores them.
   const passthrough = context.deps?.read ?? issuePassthroughRead;
   const readThrough: typeof issuePassthroughRead = async (...args) => {
      const r = await passthrough(...args);
      return read.select ? { ...r, selectSQL: read.select(r.selectSQL) } : r;
   };
   const queryMetadata = originQueryMetadata(order, context);
   const common = {
      destinationName: site.destinationName,
      destinationConnection: site.destinationConnection,
      sourceConnection: origin,
      buildSQL: read.wrap(planned.sql),
      physicalTableName: order.table,
      environmentPath: site.environmentPath,
      ...(context.signal ? { signal: context.signal } : {}),
      ...(queryMetadata ? { queryMetadata } : {}),
      deps: { ...context.deps, read: readThrough },
   };
   if (order.mode === "incremental") {
      let applied: CommittedDelta | undefined;
      await buildGeneration({
         ...common,
         delta: async ({ session, sourceType, handle }) => {
            applied = await commitDelta(
               order,
               site,
               session,
               planned.sql,
               read,
               (deltaSQL) =>
                  readThrough(
                     session,
                     sourceType,
                     handle,
                     deltaSQL,
                     queryMetadata,
                  ).then((r) => r.selectSQL),
               { nonce, owner: context.owner },
            );
         },
      }).catch((error: unknown) => {
         // The delta committed; a step after it failed.
         if (applied === undefined) throw error;
         afterCommitFailed(order, error);
      });
      // Committed (or settled): the reads that confirm it finish, a stop no
      // longer ending their wait for a session (the scope's `waitSignal`).
      enterSessionScope({ waitSignal: undefined });
      return confirmDelta(site, order, applied!);
   }
   const commit = fullGenerationCommit(
      order,
      site,
      { nonce, owner: context.owner },
      read,
   );
   const built = await buildGeneration({
      ...common,
      declaredColumns: planned.columns,
      extract: {
         beforeCommit: commit.beforeCommit,
         afterCommit: commit.afterCommit,
      },
   }).catch(async (error: unknown) => {
      await commit.settle(error);
      return undefined;
   });
   // Committed (or settled): the reads that confirm it finish, a stop no
   // longer ending their wait for a session (the scope's `waitSignal`).
   enterSessionScope({ waitSignal: undefined });
   const confirmed = await confirmedApart(site, order, async () => ({}));
   return {
      ...confirmed,
      schema: commit.columns(built?.schema ?? []),
      rowCount: built?.rowCount ?? null,
      ...(typeof built?.readCost?.bytesScanned === "number"
         ? { readBytes: built.readCost.bytesScanned }
         : {}),
   };
}

/**
 * A chained generation: computed in the destination's session from the
 * upstream generations it reads, each renamed to its table and pinned to
 * its snapshot, and held first to the package's extract-bound scope: the
 * upstreams' tables, and nothing else of the catalog.
 */
async function buildChained(
   order: ExtractBuildOrder,
   site: Site,
   upstreams: readonly EchoedGeneration[],
   nonce: string,
   context: ExtractBuildContext,
): Promise<GenerationWritten> {
   const { planned } = order;
   const renames = new Map<string, string>();
   for (const u of upstreams) renames.set(u.address, u.table);
   const extractSchema = site.schema.toLowerCase();
   const renamed = renameIdentifiers(planned.sql, renames, extractSchema);
   const read = await boundCatalogReads(renamed, {
      catalog: site.destinationName.toLowerCase(),
      schemas: await context.managedSchemas(planned.connection),
      extractSchema,
      extracts: new Set(upstreams.map((u) => u.table)),
   });
   if ("refused" in read) {
      throw new ExtractBuildRefusedError(
         `its query reads ${read.refused}, which a chained extract may not: it reads only the package's own extracts`,
      );
   }
   if (read.reads.moved.length > 0) {
      throw new ExtractBuildRefusedError(
         "its query reads a table of the managed database besides the package's own extracts, which a chained build does not read",
      );
   }
   const commit = fullGenerationCommit(
      order,
      site,
      { nonce, owner: context.owner },
      plainRead(),
   );
   const written = await withDestinationSession(
      site,
      { purpose: "extract_build", build: true, signal: context.signal },
      async (session) => {
         // Each upstream generation is read at the snapshot the catalog
         // tags as its own, never at a version an echoed entry names
         // otherwise, nor at its table's head, which later generations
         // built on it have moved.
         const tagged = await taggedSnapshots(
            (q) => rowsOf(session, q),
            site.destinationName,
            upstreams.map((u) => u.address),
         );
         const pinned = new Map<string, { table: string; snapshot?: number }>();
         for (const u of upstreams) {
            const own = tagged.find(
               (t) => t.address === u.address && t.generation === u.generation,
            );
            if (own?.snapshot !== u.snapshot) {
               throw new ExtractBuildRefusedError(
                  `its upstream ${u.target}'s generation ${u.generation} is not at snapshot ${u.snapshot} in the catalog`,
               );
            }
            if (!isHere(site, u, own)) {
               throw new ExtractBuildRefusedError(
                  `its upstream ${u.target}'s generation ${u.generation} is not where storage destination ${site.destinationName} is now, or its catalog there holds another build: build ${u.target} again first`,
               );
            }
            pinned.set(u.address, { table: u.table, snapshot: own.snapshot });
         }
         const sql = await ducklakeSelect(
            session,
            renameIdentifiers(planned.sql, pinned, extractSchema),
         );
         if (order.mode === "incremental") {
            return commitDelta(
               order,
               site,
               session,
               sql,
               plainRead(),
               async (d) => d,
               { nonce, owner: context.owner },
            );
         }
         const schema = await createTableAndDescribe(
            session,
            commit.target,
            sql,
            {
               writeOnce: true,
               beforeCommit: () => commit.beforeCommit(session),
               afterCommit: commit.afterCommit,
            },
         );
         return commit.columns(schema);
      },
   ).catch(async (error: unknown) => {
      await commit.settle(error);
      // Landed with its reply lost: the DESCRIBE never answered, so the entry
      // records no schema, as a staged build's does.
      return [];
   });
   // Committed (or settled): the reads that confirm it finish, a stop no
   // longer ending their wait for a session (the scope's `waitSignal`).
   enterSessionScope({ waitSignal: undefined });
   if (!Array.isArray(written)) return confirmDelta(site, order, written);
   return { ...(await confirmedWithRowCount(site, order)), schema: written };
}
