// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When the fcj index of a package is built, and what a request sees meanwhile.
 * No request starts a build, and none waits for one: a search that finds the
 * build running answers `retrieval: "indexing"`.
 *
 * - **A load** makes the index from stored rows before its package serves
 *   ({@link indexFromStored}), so a restart, or a version whose texts are all
 *   stored, answers at once. Only when a row is missing is a build queued,
 *   once the package serves. One index per Package instance; a reload is a
 *   new Package, and the content keys make its index cheap.
 * - **A start** makes the indexes after its last compile, one at a time, before
 *   the server is ready (`RetrievalService.indexWhatStarted`): beside the
 *   compiles they would raise the peak of the memory.
 * - **A bind** of new data queues one ({@link refreshValuesAfterBind}).
 * - **Once a minute** {@link checkIndexes} queues what came due: a build that
 *   failed, after PROVIDER_FAILURE_COOLDOWN_MS or as soon as a credential
 *   file changed; a key that arrived; an embedding address that moved; and
 *   values that are due or were refused. Values are read only for a package
 *   that was searched since its last build, so a server that nobody asks
 *   keeps no warehouse awake.
 *
 * An index that is built again keeps serving until the new one lands. One
 * built while a credential file held no key (no embedding key: no vectors;
 * no LLM key, at the start or at any index-time LLM call: missing questions,
 * doc parts or summaries) records what it lacked. A key the provider refuses
 * (401, 403) is a provider failure, not a missing key: the build fails, as
 * it does for any other provider error.
 */

import { redactSecrets } from "../../redaction";
import { credentialDigest, noCredentialIn } from "../llm/credential_file";
import type {
   ChatModel,
   ChatRequest,
   EmbeddingModel,
   JsonChatRequest,
} from "../llm/types";
import { deletePackageRows } from "./purge";
import {
   embeddingConfigured,
   embeddingCredential,
   getEmbeddingProvider,
} from "../llm/embedding_provider";
import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/server_root/environment_ports";
import type { Package } from "../../service/package/package";
import { fcjSettingsOf } from "../../service/package/package_retrieval_settings";
import { getDimensionValueSettings } from "../../settings/retrieval_config";
import { logger } from "../../logger";
import { PROVIDER_FAILURE_COOLDOWN_MS } from "../shared";
import type { RetrievalRegistry } from "../registry";
import { SyncRequestBudget } from "../llm/llm_calls";
import { packageIndexOf } from "../model/package_entities";
import {
   currentSummaryHashes,
   resolveSourceSummarySettings,
   loadSourceSummaries,
   resolveSourceSummaries,
} from "./source_summaries";
import type { CredentialLack, FcjState } from "./fcj_state";
import { buildFcjIndex, type FcjIndex } from "./index_build";
import type { VectorProgress } from "./vectors";
import { indexValueFetcherFor } from "./values_index";
import { NotStoredError, type StoredOnly } from "./stored_only";
import { valueRefreshOf } from "./value_refresh";

/**
 * The state a search and a status read answer from. A ready index whose
 * vectors were made at another address than a call goes to now is as good as
 * none: ranked with them, a search text embedded at the new address would give
 * a wrong order with no sign of it. It reads as being built until the rebuild
 * that {@link checkIndexes} starts has landed, or as failed while a failed one
 * waits.
 */
export function fcjStateOf(
   registry: RetrievalRegistry,
   pkg: Package,
): FcjState | undefined {
   const state = registry.engineStates.get(pkg);
   if (state?.status !== "ready" || !madeElsewhere(state)) return state;
   if (state.rebuildError === undefined) {
      return {
         status: "building",
         ...(state.rebuildProgress ? { progress: state.rebuildProgress } : {}),
      };
   }
   return {
      status: "error",
      message: state.rebuildError,
      failedAt:
         (state.rebuildAt ?? Date.now()) -
         valueRetryDelayMs(state.rebuildFailures ?? 1),
      failedWith: state.failedWith ?? "",
   };
}

/** The chat model the index-time steps use, or null when the LLM is off. */
function fcjChat(registry: RetrievalRegistry): ChatModel | null {
   try {
      return registry.chat.model();
   } catch (error) {
      logger.warn("[get_context fcj] The LLM client could not be built", {
         error: error instanceof Error ? error.message : String(error),
      });
      return null;
   }
}

/** What a build is of and works with. */
export interface IndexArgs {
   /** Holds the build state, the sync queue and what the build reads with. */
   registry: RetrievalRegistry;
   environmentStore: PackageLookup & Partial<EnvironmentPeek>;
   /** Where the build writes, and where a dropped package's rows are deleted. */
   catalog: CatalogDatabase;
   environmentName: string;
   packageName: string;
   pkg: Package;
}

/**
 * Make the index of a package that is about to serve from stored rows alone,
 * for {@link startIndex} to put in force. It sends nothing and reads no
 * database. When a row is missing it makes none, and the package's build is
 * queued once it serves. Never throws.
 */
export async function indexFromStored(args: IndexArgs): Promise<void> {
   const { registry, pkg } = args;
   if (registry.loadedIndexes.has(pkg) || registry.engineStates.has(pkg)) {
      return;
   }
   const storedOnly: StoredOnly = { deletes: [] };
   let lastSyncedAt: number | undefined;
   // From before the values are looked up, so that no bind is missed.
   const bound = { anew: false };
   const unwatch = pkg.materialization?.()?.onBoundDataChanged(() => {
      bound.anew = true;
   });
   try {
      const { index, lacked, incomplete } = await buildFor(
         args,
         (_progress, lastWrittenAt) => {
            lastSyncedAt = lastWrittenAt;
         },
         undefined,
         {},
         storedOnly,
      );
      registry.loadedIndexes.set(pkg, {
         index,
         lacked,
         incomplete,
         ...(lastSyncedAt !== undefined ? { lastSyncedAt } : {}),
         bound,
         unwatch,
         deletes: storedOnly.deletes,
      });
   } catch (error) {
      unwatch?.();
      if (error instanceof NotStoredError) return;
      logger.warn(
         "[get_context fcj] The search index could not be made from what is stored; it is built once the package serves",
         {
            environmentName: args.environmentName,
            packageName: args.packageName,
            error: error instanceof Error ? error.message : String(error),
         },
      );
   }
}

/**
 * A package serves: put the index its load made in force, and queue what it
 * still wants, or queue its first build.
 */
export function startIndex(args: IndexArgs): void {
   const { registry, environmentName, packageName, pkg } = args;
   registry.servedPackages.set(`${environmentName}\u0000${packageName}`, {
      environmentName,
      packageName,
      pkg: new WeakRef(pkg),
   });
   const loaded = registry.loadedIndexes.get(pkg);
   registry.loadedIndexes.delete(pkg);
   // A package tells of a bind when it is next read: now, for one that came
   // since the index was made.
   pkg.materialization?.();
   loaded?.unwatch?.();
   if (!loaded || registry.engineStates.has(pkg)) {
      kickFcjBuild(args);
      return;
   }
   const state = readyState(
      loaded.index,
      environmentName,
      packageName,
      0,
      loaded.lastSyncedAt,
      loaded.lacked,
   );
   registry.engineStates.set(pkg, state);
   if (state.status !== "ready") return;
   if (
      loaded.incomplete ||
      loaded.bound.anew ||
      // Values that came due while the server was down are read again
      // whether or not anybody searches.
      rebuildDue(registry, state, true)
   ) {
      rebuildBehind(args, state);
      return;
   }
   void registry.embeddingSyncQueue.enqueue(async () => {
      // Another copy's rows are its own to judge.
      if (!stillServed(args)) return;
      for (const run of loaded.deletes) await run();
   });
}

/** Queue what came due for each package that serves. Run once a minute. */
export function checkIndexes(
   args: Pick<IndexArgs, "registry" | "environmentStore" | "catalog">,
): void {
   const { servedPackages } = args.registry;
   for (const [key, { environmentName, packageName, pkg: ref }] of [
      ...servedPackages,
   ]) {
      const pkg = ref.deref();
      const of = pkg && { ...args, environmentName, packageName, pkg };
      if (of && stillServed(of)) kickFcjBuild(of);
      else servedPackages.delete(key);
   }
}

/**
 * Queue a build of `pkg`'s index unless one is running, done, or failed
 * inside the cool-down under the credentials in force now. Never throws; the
 * outcome lands in the state.
 */
export function kickFcjBuild(args: IndexArgs): void {
   const { registry, environmentName, packageName, pkg } = args;
   const states = registry.engineStates;
   const state = states.get(pkg);
   if (state?.status === "building") return;
   if (state?.status === "ready") {
      if (rebuildDue(registry, state, registry.searched.has(pkg))) {
         rebuildBehind(args, state);
      }
      return;
   }
   if (
      state?.status === "error" &&
      Date.now() - state.failedAt < PROVIDER_FAILURE_COOLDOWN_MS &&
      state.failedWith === credentialsNow(registry)
   ) {
      return;
   }
   registry.searched.delete(pkg);
   const building: FcjState = { status: "building", startedAt: Date.now() };
   states.set(pkg, building);
   void registry.embeddingSyncQueue.enqueue(async () => {
      // A package unloaded, deleted or replaced while this waited must stay gone.
      if (!stillServed(args)) {
         states.delete(pkg);
         return;
      }
      const onProgress = (progress: VectorProgress, lastWrittenAt?: number) => {
         building.progress = progress;
         building.lastSyncedAt = lastWrittenAt;
      };
      // Shared by both attempts below, so a build that runs twice still
      // makes at most one retrieval.llm.maxCallsPerSync of LLM calls.
      const spend: LlmSpend = {};
      let startedWith = credentialsNow(registry);
      try {
         let built: Awaited<ReturnType<typeof buildFor>>;
         try {
            built = await buildFor(args, onProgress, undefined, spend);
         } catch (error) {
            // The embedding key left the file partway through a first build.
            // There is no index to keep serving, so build once more as a
            // build that started without the key would: without vectors,
            // recording the lack, so the key's return builds again.
            if (!noCredentialIn(error) || !stillServed(args)) throw error;
            logger.info(
               "[get_context fcj] A credential file lost its key during the first build; building without it",
               { environmentName, packageName },
            );
            delete building.progress;
            startedWith = credentialsNow(registry);
            built = await buildFor(args, onProgress, undefined, spend);
         }
         if (await droppedDuringBuild(args, states)) return;
         const ready = readyState(
            built.index,
            environmentName,
            packageName,
            0,
            building.lastSyncedAt,
            built.lacked,
         );
         states.set(pkg, ready);
         if (building.rebound && ready.status === "ready") {
            rebuildBehind(args, ready);
         }
      } catch (error) {
         const message = error instanceof Error ? error.message : String(error);
         logger.warn("[get_context fcj] The search index could not be built", {
            environmentName,
            packageName,
            error: message,
         });
         states.set(pkg, {
            status: "error",
            message,
            failedAt: Date.now(),
            failedWith: startedWith,
         });
      }
   });
}

/**
 * A bind served new data an `#(index)` dimension of `pkg` reads: build its
 * index again behind the one serving, so a value search finds the new
 * values without a reload. Only the dimensions whose bound data changed are
 * read again; every other read is reused (buildValueIndex's read key). A
 * build or rebuild already running builds again once it lands, since it may
 * have read before the bind. Nothing to do before the first build is queued,
 * or after one failed: the next build reads the data bound then. Only
 * schedules work, on the queue every build runs on, so it holds neither
 * the bind nor a request, and the reads take query slots as any build's do.
 * Nor during a failed rebuild's cool-down: the rebuild due after it reads
 * the data bound by then.
 */
export function refreshValuesAfterBind(
   args: IndexArgs,
   /** Whether the bind reached any of these indexed dimensions. */
   reaches: (
      fields: { modelPath: string; sourceName: string; fieldName: string }[],
   ) => boolean,
): void {
   // No value is read with value search off, so there is nothing to refresh.
   if (
      !getDimensionValueSettings().enabled ||
      !fcjSettingsOf(args.pkg.getRetrievalSettings?.()).values
   ) {
      return;
   }
   const state = args.registry.engineStates.get(args.pkg);
   if (!state || state.status === "error") return;
   // A build still running has no catalog yet: it may have read before the
   // bind, so it builds again.
   if (state.status === "building") {
      state.rebound = true;
      return;
   }
   const fields = [...state.index.catalog.nodes.values()]
      .filter((n) => n.kind === "dimension" && n.indexed)
      .map((n) => ({
         modelPath: n.modelPaths[0],
         sourceName: n.source,
         fieldName: n.name,
      }));
   if (!reaches(fields)) return;
   if (state.rebuilding) {
      state.rebound = true;
      return;
   }
   // A failed rebuild's cool-down still running: the rebuild that falls due
   // after it reads the changed dimensions, since their read key carries
   // the bound data, so building now would only ask a failing path early.
   if (
      state.rebuildFailures !== undefined &&
      state.rebuildAt !== undefined &&
      Date.now() < state.rebuildAt
   ) {
      return;
   }
   rebuildBehind(args, state);
}

/**
 * Whether `pkg` is still the package served under its name. A store that
 * cannot say (a spec's stand-in, with no peekEnvironment) counts as served;
 * the real store always can, so an unloaded, deleted or replaced package
 * answers false.
 */
function stillServed(args: {
   environmentStore: PackageLookup & Partial<EnvironmentPeek>;
   environmentName: string;
   packageName: string;
   pkg: Package;
}): boolean {
   const store = args.environmentStore;
   if (typeof store.peekEnvironment !== "function") return true;
   const environment = store.peekEnvironment(args.environmentName);
   return environment?.peekPackage?.(args.packageName) === args.pkg;
}

/**
 * Whether any package is served under `args`' environment and name: the
 * same one, or one that replaced it (a reload, a watch recompile, a new
 * version). A versioned package counts while it has a `latest`, loaded or
 * not yet loaded. A name whose delete is under way does not count: the
 * delete purges the name's rows before it unloads the package, so rows this
 * build wrote after that purge would otherwise outlive the delete. When the
 * versions cannot be read the name does not count either: purging a served
 * package's rows costs a rebuild, keeping a deleted one's keeps its stored
 * warehouse values.
 */
async function nameStillServed(
   args: Parameters<typeof stillServed>[0],
): Promise<boolean> {
   const store = args.environmentStore;
   if (typeof store.peekEnvironment !== "function") return true;
   const environment = store.peekEnvironment(args.environmentName);
   if (!environment) return false;
   if (environment.isDeletingPackage?.(args.packageName)) return false;
   if (environment.peekPackage?.(args.packageName) !== undefined) return true;
   const versions = environment.getVersionService?.();
   if (!versions) return false;
   try {
      return (await versions.latestOf(args.packageName)) !== null;
   } catch {
      return false;
   }
}

/**
 * After a build: when the package went away while it ran, drop its state.
 * When no package of its name is served any more (unloaded or deleted),
 * also remove the rows the build wrote, since the delete's own cleanup may
 * have run before them: the stored values are warehouse data and must not
 * outlive the package. A package replaced under the same name keeps them:
 * the rows are keyed by name, so they are the replacement's rows too, and
 * its build reuses every one whose input is unchanged.
 */
async function droppedDuringBuild(
   args: IndexArgs,
   states: WeakMap<Package, FcjState>,
): Promise<boolean> {
   if (stillServed(args)) return false;
   states.delete(args.pkg);
   if (await nameStillServed(args)) return true;
   try {
      await deletePackageRows(
         args.catalog,
         args.environmentName,
         args.packageName,
      );
   } catch (error) {
      logger.warn(
         "[get_context fcj] The rows of a package removed during its index build could not be deleted",
         {
            environmentName: args.environmentName,
            packageName: args.packageName,
            error: error instanceof Error ? error.message : String(error),
         },
      );
   }
   return true;
}

/** The longest wait between builds for unread values. */
export const VALUE_RETRY_MAX_DELAY_MS = 3_600_000;

/**
 * The wait before building again for unread values, after `failures` builds
 * in a row left some unread: the provider cool-down, doubled each time, up to
 * an hour. A dimension that always times out is then read about once an hour
 * rather than once a minute.
 */
export function valueRetryDelayMs(failures: number): number {
   return Math.min(
      VALUE_RETRY_MAX_DELAY_MS,
      PROVIDER_FAILURE_COOLDOWN_MS * 2 ** Math.max(0, failures - 1),
   );
}

/**
 * The ready state for a new index, due for a rebuild when value reads failed,
 * and once its earliest live-source value read comes due.
 * `failuresBefore` counts the builds in a row before this one that left
 * values unread.
 */
function readyState(
   index: FcjIndex,
   environmentName: string,
   packageName: string,
   failuresBefore = 0,
   lastWrite?: number,
   lacked?: CredentialLack,
): FcjState {
   // A build that never reported a write time (no vectors step) falls back to
   // when its vectors went live.
   const lastSyncedAt =
      index.vectors.size > 0 ? (lastWrite ?? Date.now()) : undefined;
   const values = index.report.values;
   const valuesDueAt = index.valuesDueAt;
   const synced = {
      ...(lastSyncedAt !== undefined ? { lastSyncedAt } : {}),
      ...(lacked && (lacked.embedding || lacked.llm) ? { lacked } : {}),
      ...(valuesDueAt !== undefined ? { valuesDueAt } : {}),
   };
   const failed = "failed" in values ? values.failed : [];
   if (failed.length === 0) return { status: "ready", index, ...synced };
   const valueFailures = failuresBefore + 1;
   const retryAfterMs = valueRetryDelayMs(valueFailures);
   logger.warn(
      "[get_context fcj] Some #(index) values could not be read; the index serves without them and reads them again after a cool-down",
      {
         environmentName,
         packageName,
         failed,
         retryAfterMs,
      },
   );
   return {
      status: "ready",
      index,
      ...synced,
      rebuildAt: Date.now() + retryAfterMs,
      valueFailures,
   };
}

/**
 * Build a ready index again while it keeps serving: because some of its
 * value reads failed (only those are read again; the rest are stored), or
 * because a credential file gained a key it was built without. If the
 * rebuild fails, the old index stays and is due again after a cool-down that
 * doubles with each failure in a row, so a provider that keeps failing is not
 * asked once a request.
 */
function rebuildBehind(
   args: IndexArgs,
   state: Extract<FcjState, { status: "ready" }>,
): void {
   const { registry, environmentName, packageName, pkg } = args;
   const states = registry.engineStates;
   const rebuilding: Extract<FcjState, { status: "ready" }> = {
      ...state,
      rebuilding: true,
   };
   delete rebuilding.rebuildAt;
   delete rebuilding.rebound;
   states.set(pkg, rebuilding);
   registry.searched.delete(pkg);
   void registry.embeddingSyncQueue.enqueue(async () => {
      if (!stillServed(args)) {
         states.delete(pkg);
         return;
      }
      /**
       * Put the old index back, marked as lacking `kind`'s key, so that key
       * arriving starts the rebuild. No cool-down and no failure counted:
       * a missing key is not a provider failure.
       */
      const keepWaitingFor = (kind: "embedding" | "llm") => {
         logger.info(
            "[get_context fcj] A credential file holds no key for this rebuild; the earlier index keeps serving until the key is back",
            { environmentName, packageName, credential: kind },
         );
         const restored: Extract<FcjState, { status: "ready" }> = {
            ...state,
            lacked: {
               embedding:
                  (state.lacked?.embedding ?? false) || kind === "embedding",
               llm: (state.lacked?.llm ?? false) || kind === "llm",
            },
         };
         delete restored.rebuilding;
         delete restored.rebuildProgress;
         // What made this rebuild due is spent: only a cool-down for
         // unread values still ahead is kept.
         if (
            restored.rebuildAt !== undefined &&
            restored.rebuildAt <= Date.now()
         ) {
            delete restored.rebuildAt;
         }
         delete restored.rebuildError;
         delete restored.failedWith;
         delete restored.rebuildFailures;
         states.set(pkg, restored);
      };
      // What this rebuild runs without, read once and handed to the build,
      // so the check below and the build agree. A failure is not held against
      // a credential that changes after this (rebuildDue).
      const startedWith = credentialsNow(registry);
      const lackedAtStart = credentialLack(registry);
      // The key may have left the file since this was queued, possibly
      // minutes ago behind other packages' builds. An index with vectors is
      // never traded for one without.
      if (state.index.vectors.size > 0 && lackedAtStart.embedding) {
         keepWaitingFor("embedding");
         return;
      }
      try {
         const { index, lacked } = await buildFor(
            args,
            (progress) => {
               rebuilding.rebuildProgress = progress;
            },
            lackedAtStart,
         );
         if (await droppedDuringBuild(args, states)) return;
         const ready = readyState(
            index,
            environmentName,
            packageName,
            state.valueFailures ?? 0,
            undefined,
            lacked,
         );
         states.set(pkg, ready);
         if (rebuilding.rebound && ready.status === "ready") {
            rebuildBehind(args, ready);
         }
      } catch (error) {
         const noKey = noCredentialIn(error);
         if (noKey) {
            keepWaitingFor(noKey.label === "llm" ? "llm" : "embedding");
            return;
         }
         // Counted apart from unread values, so each wait doubles only with
         // the rebuilds that failed in a row.
         const rebuildFailures = (state.rebuildFailures ?? 0) + 1;
         const retryAfterMs = valueRetryDelayMs(rebuildFailures);
         const message = error instanceof Error ? error.message : String(error);
         logger.warn(
            "[get_context fcj] The search index could not be built again; the earlier index keeps serving and is built again after a cool-down",
            { environmentName, packageName, retryAfterMs, error: message },
         );
         // The old index serves on, lacking what it lacked.
         states.set(pkg, {
            status: "ready",
            index: state.index,
            ...(state.lastSyncedAt !== undefined
               ? { lastSyncedAt: state.lastSyncedAt }
               : {}),
            ...(state.lacked ? { lacked: state.lacked } : {}),
            rebuildAt: Date.now() + retryAfterMs,
            ...(state.valueFailures !== undefined
               ? { valueFailures: state.valueFailures }
               : {}),
            rebuildFailures,
            rebuildError: message,
            failedWith: startedWith,
         });
      }
   });
}

/** The LLM call budget of one build, kept across its attempts. */
interface LlmSpend {
   budget?: SyncRequestBudget;
}

async function buildFor(
   args: IndexArgs,
   onVectorProgress?: (
      progress: VectorProgress,
      lastWrittenAt?: number,
   ) => void,
   /** What the credential files lack, when the caller already read it. */
   lackedNow?: CredentialLack,
   /** The budget an earlier attempt of the same build already drew on. */
   spend: LlmSpend = {},
   storedOnly?: StoredOnly,
): Promise<{
   index: FcjIndex;
   lacked: CredentialLack;
   /** With `storedOnly`: text of the chat model's is not stored. */
   incomplete: boolean;
}> {
   const { registry, environmentStore, environmentName, packageName, pkg } =
      args;
   const pkgIndex = await packageIndexOf(
      registry.packageIndexes,
      pkg,
      packageName,
   );
   const db = args.catalog.getDuckDbConnection();
   const derived = args.catalog.getDerivedStore();
   const retrieval = pkg.getRetrievalSettings?.();
   const settings = fcjSettingsOf(retrieval);
   // A credential file with no key now: build without what it serves, and
   // build again when the key arrives (keyArrived).
   const lacked = lackedNow ?? credentialLack(registry);
   // A step that swallows its failures (the stored values' vectors) would
   // hide a key that left the file mid-build; the call itself notices it.
   let embeddingKeyLost = false;
   const baseProvider =
      embeddingConfigured() && !lacked.embedding
         ? getEmbeddingProvider()
         : null;
   const provider = baseProvider
      ? noticingNoEmbeddingKey(baseProvider, () => {
           embeddingKeyLost = true;
        })
      : null;
   const llmSettings = registry.chat.settings();
   // Index-time LLM steps swallow their failures (index_build.ts), so a key
   // that leaves the LLM file mid-build is noticed here, on the call itself.
   let llmKeyLost = false;
   const noticeNoKey = () => {
      llmKeyLost = true;
   };
   // With no LLM key now the chat is still handed to the steps, with a
   // budget of no calls: they reuse what is stored (questions, doc parts)
   // and ask for nothing, rather than dropping what the index had.
   const baseChat = llmSettings ? fcjChat(registry) : null;
   const chat = baseChat ? noticingNoKey(baseChat, noticeNoKey) : null;
   // One retrieval.llm.maxCallsPerSync for the whole build, every attempt
   // of it: summaries, doc parts and questions all draw on it.
   const budget =
      lacked.llm || storedOnly
         ? new SyncRequestBudget(0)
         : (spend.budget ??= new SyncRequestBudget(
              llmSettings?.maxCallsPerSync ?? 0,
           ));
   const shouldStop = () => !storedOnly && !stillServed(args);
   const fetcher =
      registry.valueFetcherOverride ?? indexValueFetcherFor(registry);

   // Source summaries: written by the summary step when the package has them
   // on, then read back. A failure to write them is reported, not fatal:
   // a summary only adds a line to a source's search text.
   const resolvedSummaries = resolveSourceSummarySettings(pkg, registry.chat);
   const summarySettings = resolvedSummaries && {
      ...resolvedSummaries,
      chat: noticingNoKey(resolvedSummaries.chat, noticeNoKey),
   };
   let storedSummaries:
      | Awaited<ReturnType<typeof loadSourceSummaries>>
      | undefined;
   // With no LLM key now, the stored summaries are read and none is written.
   if (summarySettings && !lacked.llm && !storedOnly) {
      try {
         await resolveSourceSummaries({
            derived,
            environmentName,
            packageName,
            entities: pkgIndex.directEntities,
            settings: summarySettings,
            budget,
            shouldStop,
         });
      } catch (error) {
         logger.warn(
            "[get_context fcj] Source summaries could not be written; building with what is stored",
            {
               environmentName,
               packageName,
               error: error instanceof Error ? error.message : String(error),
            },
         );
      }
   }
   let summariesMissing = false;
   if (summarySettings) {
      const wanted = currentSummaryHashes(
         pkgIndex.directEntities,
         summarySettings,
         registry.summaryHashes,
      );
      storedSummaries = await loadSourceSummaries(
         derived,
         environmentName,
         packageName,
         wanted,
      );
      summariesMissing = storedSummaries.size < wanted.size;
   }
   const index = await buildFcjIndex({
      pkgIndex,
      db,
      derived,
      provider,
      environmentName,
      packageName,
      settings,
      ...(chat && llmSettings
         ? {
              llm: {
                 chat,
                 concurrency: Math.max(1, llmSettings.concurrency),
                 maxCallsPerSync: llmSettings.maxCallsPerSync,
                 ...(retrieval?.prompts.docParts
                    ? {
                         docPartsInstructions: retrieval.prompts.docParts.text,
                      }
                    : {}),
                 ...(retrieval?.prompts.questions
                    ? {
                         questionsInstructions:
                            retrieval.prompts.questions.text,
                      }
                    : {}),
              },
           }
         : {}),
      ...(storedSummaries ? { storedSummaries } : {}),
      valueRead: {
         environmentStore,
         fetcher,
         // Read for each dimension just before its values are.
         boundData: (node) =>
            pkg.materialization?.().indexedDataIdentity({
               modelPath: node.modelPaths[0],
               sourceName: node.source,
               fieldName: node.name,
            }) ?? "",
         // A live-source dimension re-reads on its own window, else the
         // package's, else its schedule, else daily (value_refresh.ts).
         refresh: (node) =>
            valueRefreshOf(node.indexWindow, {
               window: pkg.getMaterializationConfig?.()?.freshness?.window,
               schedule: pkg.getMaterializationConfig?.()?.schedule,
            }),
      },
      budget,
      // A package removed mid-build stops reading values and embedding.
      shouldStop,
      ...(storedOnly ? { storedOnly } : {}),
      ...(onVectorProgress ? { onVectorProgress } : {}),
   });
   return {
      index,
      lacked: {
         embedding: lacked.embedding || embeddingKeyLost,
         llm: lacked.llm || llmKeyLost,
      },
      incomplete: !lacked.llm && (summariesMissing || budget.refused),
   };
}

/**
 * `provider`, calling `onNoKey` when a call finds no key in the embedding
 * credential file. The error is thrown on as it was.
 */
function noticingNoEmbeddingKey(
   provider: EmbeddingModel,
   onNoKey: () => void,
): EmbeddingModel {
   const noticed = (error: unknown) => {
      if (noCredentialIn(error)) onNoKey();
      return error;
   };
   return {
      provider: provider.provider,
      model: provider.model,
      get address() {
         try {
            return provider.address;
         } catch (error) {
            throw noticed(error);
         }
      },
      dimensions: provider.dimensions,
      maxBatch: provider.maxBatch,
      minSimilarity: provider.minSimilarity,
      queryPrefix: provider.queryPrefix,
      documentPrefix: provider.documentPrefix,
      async embed(texts, options) {
         try {
            return await provider.embed(texts, options);
         } catch (error) {
            throw noticed(error);
         }
      },
      async embedBatch(texts, timeoutMs, retry) {
         try {
            return await provider.embedBatch(texts, timeoutMs, retry);
         } catch (error) {
            throw noticed(error);
         }
      },
   };
}

/**
 * `chat`, calling `onNoKey` when a call finds no key in the LLM credential
 * file. The error is thrown on as it was.
 */
function noticingNoKey(chat: ChatModel, onNoKey: () => void): ChatModel {
   const noticed = (error: unknown) => {
      if (noCredentialIn(error)) onNoKey();
      return error;
   };
   return {
      provider: chat.provider,
      model: chat.model,
      async complete(req: ChatRequest) {
         try {
            return await chat.complete(req);
         } catch (error) {
            throw noticed(error);
         }
      },
      async completeJson<T>(req: JsonChatRequest<T>) {
         try {
            return await chat.completeJson(req);
         } catch (error) {
            throw noticed(error);
         }
      },
   };
}

/** Which configured credential files hold no key a call could use, now. */
function credentialLack(registry: RetrievalRegistry): CredentialLack {
   const embedding = embeddingCredential();
   return {
      embedding: embedding !== undefined && embedding.state !== "live",
      llm: !registry.chat.live(),
   };
}

/**
 * The credentials a build started now would use, as a digest
 * ({@link credentialDigest}): equal while neither file's key, base URL or
 * headers changed. A cool-down after a failed build holds only while this is
 * what that build started with.
 */
export function credentialsNow(registry: RetrievalRegistry): string {
   return [embeddingCredential(), registry.chat.credential()]
      .map(credentialDigest)
      .join(":");
}

/** Whether a key `lacked` names is in its file now. Reads `now` only when needed. */
function arrivedSince(
   lacked: CredentialLack | undefined,
   now: () => CredentialLack,
): boolean {
   if (!lacked || (!lacked.embedding && !lacked.llm)) return false;
   const current = now();
   return (
      (lacked.embedding && !current.embedding) || (lacked.llm && !current.llm)
   );
}

/**
 * Whether a ready index is due to be built again behind itself: its
 * cool-down for unread values or a failed rebuild is over, or a key it was
 * built without has arrived. A key that arrives does not wait out a
 * cool-down for unread values. The cool-down after a failed rebuild holds
 * while the credentials are the ones that rebuild started with, so a provider
 * that keeps failing is not asked once a minute; once they change, the
 * rebuild is due. Refused values wait for `readsValues`, as due ones do.
 *
 * An index with vectors is never rebuilt while the embedding file holds no
 * key: that build would have none, and answer lexically once the key is back
 * until yet another build lands. It waits for the key.
 */
function rebuildDue(
   registry: RetrievalRegistry,
   state: Extract<FcjState, { status: "ready" }>,
   /** Whether values may be read again now. */
   readsValues: boolean,
): boolean {
   if (state.rebuilding) return false;
   let now: CredentialLack | undefined;
   const current = () => (now ??= credentialLack(registry));
   const cooledDown =
      (state.rebuildAt !== undefined &&
         Date.now() >= state.rebuildAt &&
         (readsValues || state.rebuildError !== undefined)) ||
      // A live-source dimension's values came due (value_refresh.ts); a
      // failed rebuild's cool-down still ahead waits first.
      (readsValues &&
         state.valuesDueAt !== undefined &&
         Date.now() >= state.valuesDueAt &&
         (state.rebuildAt === undefined || Date.now() >= state.rebuildAt));
   const credentialChanged =
      state.rebuildError === undefined
         ? arrivedSince(state.lacked, current)
         : state.failedWith !== credentialsNow(registry);
   if (!cooledDown && !credentialChanged && !addressMoved(state)) return false;
   if (state.index.vectors.size > 0 && current().embedding) return false;
   return true;
}

/**
 * Whether a ready index is due because its vectors were made at another
 * address than the one a call would go to now. A failed rebuild waits for its
 * cool-down, or for the next change.
 */
function addressMoved(state: Extract<FcjState, { status: "ready" }>): boolean {
   return state.rebuildError === undefined && madeElsewhere(state);
}

function madeElsewhere(state: Extract<FcjState, { status: "ready" }>): boolean {
   const { provider, address } = state.index;
   if (!provider || !address) return false;
   try {
      return provider.address !== address;
   } catch {
      // No credential to call with now.
      return false;
   }
}

/**
 * How much of `pkg`'s index holds vectors: while building, as far as the
 * vectors step has got (zero before it starts); once ready, what the index
 * serves. Zero with no build, or after a failed one.
 */
export function fcjVectorProgressOf(
   registry: RetrievalRegistry,
   pkg: Package,
): VectorProgress {
   const state = fcjStateOf(registry, pkg);
   if (state?.status === "building" && state.progress) return state.progress;
   if (state?.status !== "ready") {
      return {
         totalRows: 0,
         embeddedRows: 0,
         totalEntities: 0,
         embeddedEntities: 0,
      };
   }
   const { index } = state;
   let embeddedRows = 0;
   for (const facets of index.vectors.values()) embeddedRows += facets.length;
   return {
      totalRows: index.report.vectors.rows,
      embeddedRows,
      // Every node is searched and wants a row.
      totalEntities: index.catalog.nodes.size,
      embeddedEntities: index.vectors.size,
   };
}

/** When the package's vectors were last written, as ISO 8601; undefined before any were. */
export function fcjLastSyncedAtOf(
   registry: RetrievalRegistry,
   pkg: Package,
): string | undefined {
   const state = fcjStateOf(registry, pkg);
   const at =
      state?.status === "building" || state?.status === "ready"
         ? state.lastSyncedAt
         : undefined;
   return at === undefined ? undefined : new Date(at).toISOString();
}

/** The state as the REST Package resource reports it, under `embeddingIndex.fcj`. */
export function fcjStatusOf(
   registry: RetrievalRegistry,
   pkg: Package,
): Record<string, unknown> {
   const state = fcjStateOf(registry, pkg);
   if (!state) return { engine: "fcj", status: "indexing" };
   if (state.status === "building") {
      return {
         engine: "fcj",
         status: "indexing",
         ...(state.startedAt !== undefined
            ? { startedAt: new Date(state.startedAt).toISOString() }
            : {}),
      };
   }
   if (state.status === "error") {
      return {
         engine: "fcj",
         status: "error",
         lastError: { message: redactSecrets(state.message) },
      };
   }
   return {
      engine: "fcj",
      status: "ready",
      build: state.index.report,
      ...(state.rebuildAt !== undefined
         ? { valuesRebuildAt: new Date(state.rebuildAt).toISOString() }
         : {}),
   };
}
