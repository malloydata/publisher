// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When the fcj index of a package is built, and what a request sees meanwhile.
 *
 * One build per Package instance, queued at load (wired to the
 * package-loaded hook) and, failing that, by the first request. A request
 * that finds the build running answers `retrieval: "indexing"` and never
 * waits on it. A failed build is retried
 * by a request that arrives after PROVIDER_FAILURE_COOLDOWN_MS. A reload is a
 * new Package, so it gets a new build; the content caches make that cheap.
 *
 * A build whose value reads were refused for a reason that clears on its own
 * (the query cap, a timeout; see ValueBuildReport.failed) is ready but
 * missing those values. It keeps serving, and a request that arrives after
 * PROVIDER_FAILURE_COOLDOWN_MS rebuilds it in the background, so the values
 * are not left out until the next reload. At most one such rebuild runs per
 * cool-down, and only while requests arrive.
 *
 * A build made while a credential file held no key (no embedding key: no
 * vectors; no LLM key, at the start or at any index-time LLM call: missing
 * questions, doc parts or summaries) is remembered on the registry. When the
 * file next gains a key, the build starts again for every such package,
 * while its index keeps serving ({@link startBuildsAwaitingCredential}). A
 * key the provider refuses (401, 403) is a provider failure, not a missing
 * key: the build fails, as it does for any other provider error.
 */

import {
   noCredentialIn,
   offCredentialFileChange,
   onCredentialFileChange,
} from "../llm/credential_file";
import { createChatModel } from "../llm/registry";
import type {
   ChatModel,
   ChatRequest,
   JsonChatRequest,
   LlmSettings,
} from "../llm/types";
import { deleteEngineRows } from "./catalog_store";
import {
   embeddingConfigured,
   embeddingCredential,
   getEmbeddingProvider,
} from "../llm/embedding_provider";
import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/environment_ports";
import type { Package } from "../../service/package";
import {
   type FcjJudgeLlm,
   fcjSettingsOf,
} from "../../service/package_retrieval_settings";
import { logger } from "../../logger";
import { PROVIDER_FAILURE_COOLDOWN_MS } from "../shared";
import type { RetrievalRegistry } from "../registry";
import { SyncRequestBudget } from "../llm/llm_calls";
import { getPackageIndex } from "../model/package_entities";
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

export function fcjStateOf(
   registry: RetrievalRegistry,
   pkg: Package,
): FcjState | undefined {
   return registry.engineStates.get(pkg);
}

/** The chat model the index-time steps and the judge use, or null when the LLM is off. */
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

/**
 * The judge's chat model under `retrieval.fcj.judgeLlm`: the operator's
 * `retrieval.llm` (provider, host, key, timeouts and limits) with the model
 * name the package gave. Null `judgeLlm` means {@link fcjChat}. Throws when
 * that client cannot be built: a judge that was asked for must not be
 * skipped quietly, so the request fails instead.
 */
export function fcjJudgeChat(
   registry: RetrievalRegistry,
   judgeLlm: FcjJudgeLlm | null,
): ChatModel | null {
   if (!judgeLlm) return fcjChat(registry);
   const base = registry.chat.settings();
   if (!base) return null;
   const settings: LlmSettings = { ...base, model: judgeLlm.model };
   const fingerprint = JSON.stringify(settings);
   // Cached on the settings, as the chat model slot is, so the model's
   // cooldown state survives between requests.
   if (!registry.judgeChat || registry.judgeChat.fingerprint !== fingerprint) {
      try {
         registry.judgeChat = { fingerprint, model: createChatModel(settings) };
      } catch (error) {
         const message = error instanceof Error ? error.message : String(error);
         throw new Error(
            `retrieval.fcj.judgeLlm (${base.provider}/${judgeLlm.model}) could not be built: ${message}`,
         );
      }
   }
   return registry.judgeChat.model;
}

/**
 * Queue a build of `pkg`'s index unless one is running, done, or failed
 * inside the cool-down. Never throws; the outcome lands in the state.
 */
export function kickFcjBuild(args: {
   /** Holds the build state, the sync queue and what the build reads with. */
   registry: RetrievalRegistry;
   environmentStore: PackageLookup & Partial<EnvironmentPeek>;
   /** Where the build writes, and where a dropped package's rows are deleted. */
   catalog: CatalogDatabase;
   environmentName: string;
   packageName: string;
   pkg: Package;
}): void {
   const { registry, environmentName, packageName, pkg } = args;
   const states = registry.engineStates;
   const state = states.get(pkg);
   if (state?.status === "building") return;
   if (state?.status === "ready") {
      if (
         state.rebuilding ||
         state.rebuildAt === undefined ||
         Date.now() < state.rebuildAt
      ) {
         return;
      }
      rebuildBehind(args, state);
      return;
   }
   if (
      state?.status === "error" &&
      Date.now() - state.failedAt < PROVIDER_FAILURE_COOLDOWN_MS
   ) {
      return;
   }
   const building: FcjState = { status: "building", startedAt: Date.now() };
   states.set(pkg, building);
   void registry.embeddingSyncQueue.enqueue(async () => {
      // A package unloaded, deleted or replaced while this waited must stay gone.
      if (!stillServed(args)) {
         states.delete(pkg);
         return;
      }
      try {
         const { index, lacked } = await buildFor(
            args,
            (progress, lastWrittenAt) => {
               building.progress = progress;
               building.lastSyncedAt = lastWrittenAt;
            },
         );
         if (await droppedDuringBuild(args, states)) return;
         recordCredentialWait(args, lacked);
         states.set(
            pkg,
            readyState(
               index,
               environmentName,
               packageName,
               0,
               building.lastSyncedAt,
            ),
         );
      } catch (error) {
         const message = error instanceof Error ? error.message : String(error);
         logger.warn("[get_context fcj] The search index could not be built", {
            environmentName,
            packageName,
            error: message,
         });
         // A key that went away mid-build: build again when it is back.
         recordCredentialWait(args, credentialLack(registry));
         states.set(pkg, { status: "error", message, failedAt: Date.now() });
      }
   });
}

/**
 * Whether `pkg` is still the package served under its name. A store that
 * cannot say (a spec's stand-in, with no peekEnvironment) counts as served;
 * the real store always can, so an unloaded, deleted or replaced package
 * answers false.
 */
function stillServed(args: Parameters<typeof kickFcjBuild>[0]): boolean {
   const store = args.environmentStore;
   if (typeof store.peekEnvironment !== "function") return true;
   const environment = store.peekEnvironment(args.environmentName);
   return environment?.peekPackage?.(args.packageName) === args.pkg;
}

/**
 * After a build: when the package went away while it ran, drop its state and
 * remove the rows the build wrote, since the delete's own cleanup may have
 * run before them. The stored values are warehouse data and must not
 * outlive the package.
 */
async function droppedDuringBuild(
   args: Parameters<typeof kickFcjBuild>[0],
   states: WeakMap<Package, FcjState>,
): Promise<boolean> {
   if (stillServed(args)) return false;
   states.delete(args.pkg);
   try {
      await deleteEngineRows(
         args.catalog.getDuckDbConnection(),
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
 * The ready state for a new index, due for a rebuild when value reads failed.
 * `failuresBefore` counts the builds in a row before this one that left
 * values unread.
 */
function readyState(
   index: FcjIndex,
   environmentName: string,
   packageName: string,
   failuresBefore = 0,
   lastWrite?: number,
): FcjState {
   // A build that never reported a write time (no vectors step) falls back to
   // when its vectors went live.
   const lastSyncedAt =
      index.vectors.size > 0 ? (lastWrite ?? Date.now()) : undefined;
   const synced = lastSyncedAt !== undefined ? { lastSyncedAt } : {};
   const values = index.report.values;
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
   args: Parameters<typeof kickFcjBuild>[0],
   state: Extract<FcjState, { status: "ready" }>,
): void {
   const { registry, environmentName, packageName, pkg } = args;
   const states = registry.engineStates;
   const rebuilding: Extract<FcjState, { status: "ready" }> = {
      ...state,
      rebuilding: true,
   };
   delete rebuilding.rebuildAt;
   states.set(pkg, rebuilding);
   void registry.embeddingSyncQueue.enqueue(async () => {
      if (!stillServed(args)) {
         states.delete(pkg);
         return;
      }
      let lastWrite: number | undefined;
      try {
         const { index, lacked } = await buildFor(
            args,
            (progress, lastWrittenAt) => {
               rebuilding.rebuildProgress = progress;
               lastWrite = lastWrittenAt;
            },
         );
         if (await droppedDuringBuild(args, states)) return;
         recordCredentialWait(args, lacked);
         states.set(
            pkg,
            readyState(
               index,
               environmentName,
               packageName,
               state.valueFailures ?? 0,
               lastWrite,
            ),
         );
      } catch (error) {
         const valueFailures = (state.valueFailures ?? 0) + 1;
         const retryAfterMs = valueRetryDelayMs(valueFailures);
         const message = error instanceof Error ? error.message : String(error);
         logger.warn(
            "[get_context fcj] The search index could not be built again; the earlier index keeps serving and is built again after a cool-down",
            { environmentName, packageName, retryAfterMs, error: message },
         );
         // A key that left the file mid-build: build again when it is back.
         recordCredentialWait(args, credentialLack(registry));
         states.set(pkg, {
            status: "ready",
            index: state.index,
            ...(state.lastSyncedAt !== undefined
               ? { lastSyncedAt: state.lastSyncedAt }
               : {}),
            rebuildAt: Date.now() + retryAfterMs,
            valueFailures,
            rebuildError: message,
         });
      }
   });
}

async function buildFor(
   args: {
      registry: RetrievalRegistry;
      environmentStore: PackageLookup;
      catalog: CatalogDatabase;
      environmentName: string;
      packageName: string;
      pkg: Package;
   },
   onVectorProgress?: (
      progress: VectorProgress,
      lastWrittenAt?: number,
   ) => void,
): Promise<{ index: FcjIndex; lacked: CredentialLack }> {
   const { registry, environmentStore, environmentName, packageName, pkg } =
      args;
   const pkgIndex = await getPackageIndex(
      registry.packageIndexes,
      environmentStore,
      environmentName,
      packageName,
   );
   const db = args.catalog.getDuckDbConnection();
   const retrieval = pkg.getRetrievalSettings?.();
   const settings = fcjSettingsOf(retrieval);
   // A credential file with no key now: build without what it serves, and
   // build again when the key arrives (startBuildsAwaitingCredential).
   const lacked = credentialLack(registry);
   const provider =
      embeddingConfigured() && !lacked.embedding
         ? getEmbeddingProvider()
         : null;
   const llmSettings = registry.chat.settings();
   // Index-time LLM steps swallow their failures (index_build.ts), so a key
   // that leaves the LLM file mid-build is noticed here, on the call itself.
   let llmKeyLost = false;
   const noticeNoKey = () => {
      llmKeyLost = true;
   };
   const baseChat = llmSettings && !lacked.llm ? fcjChat(registry) : null;
   const chat = baseChat ? noticingNoKey(baseChat, noticeNoKey) : null;
   // One retrieval.llm.maxCallsPerSync for the whole build: summaries, doc
   // parts and questions all draw on it.
   const budget = new SyncRequestBudget(llmSettings?.maxCallsPerSync ?? 0);
   const shouldStop = () => !stillServed(args);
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
   if (summarySettings && !lacked.llm) {
      try {
         await resolveSourceSummaries({
            db,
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
   if (summarySettings) {
      storedSummaries = await loadSourceSummaries(
         db,
         environmentName,
         packageName,
         currentSummaryHashes(
            pkgIndex.directEntities,
            summarySettings,
            registry.summaryHashes,
         ),
      );
   }
   const index = await buildFcjIndex({
      pkgIndex,
      db,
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
      valueRead: { environmentStore, fetcher },
      budget,
      // A package removed mid-build stops reading values and embedding.
      shouldStop,
      ...(onVectorProgress ? { onVectorProgress } : {}),
   });
   return {
      index,
      lacked: { ...lacked, llm: lacked.llm || llmKeyLost },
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
export function credentialLack(registry: RetrievalRegistry): CredentialLack {
   const embedding = embeddingCredential();
   return {
      embedding: embedding !== undefined && embedding.state !== "live",
      llm: !registry.chat.live(),
   };
}

function waitKey(environmentName: string, packageName: string): string {
   return `${environmentName}\u0000${packageName}`;
}

/** Remember, or forget, that `args.pkg`'s index was built without a key. */
function recordCredentialWait(
   args: Parameters<typeof kickFcjBuild>[0],
   lacked: CredentialLack,
): void {
   const { registry, environmentName, packageName } = args;
   const key = waitKey(environmentName, packageName);
   if (!lacked.embedding && !lacked.llm) {
      registry.awaitingCredential.delete(key);
   } else {
      registry.awaitingCredential.set(key, {
         environmentName,
         packageName,
         pkg: new WeakRef(args.pkg),
         environmentStore: args.environmentStore,
         catalog: args.catalog,
         lacked,
      });
   }
   watchCredentialFiles(registry);
}

/** Each registry's listener for credential file changes, while it has packages waiting. */
const watching = new WeakMap<RetrievalRegistry, () => void>();

/**
 * Listen for credential file changes while any package waits on a key, and
 * stop when none does. A change is noticed by whatever reads the file next
 * (a provider call, a search, an index-status read), and starts the builds
 * waiting on it there, rather than on a timer.
 */
function watchCredentialFiles(registry: RetrievalRegistry): void {
   let listener = watching.get(registry);
   if (registry.awaitingCredential.size === 0) {
      if (listener) offCredentialFileChange(listener);
      watching.delete(registry);
      return;
   }
   if (!listener) {
      // Holds the registry weakly, so it never keeps a dropped one alive.
      const ref = new WeakRef(registry);
      const self: () => void = () => {
         const live = ref.deref();
         if (live) startBuildsAwaitingCredential(live);
         else offCredentialFileChange(self);
      };
      listener = self;
      watching.set(registry, listener);
   }
   // Again each time: a no-op when subscribed, and back after a test seam
   // dropped every listener.
   onCredentialFileChange(listener);
}

/**
 * Start the build again for every package whose index was built while a
 * credential file held no key, now that the file holds one. A ready index
 * keeps serving, lexically when it has no vectors, while the new one builds.
 * Called when a credential file changes ({@link watchCredentialFiles}).
 * Cheap when nothing waits; never throws.
 */
export function startBuildsAwaitingCredential(
   registry: RetrievalRegistry,
): void {
   if (registry.awaitingCredential.size === 0) return;
   const now = credentialLack(registry);
   for (const [key, entry] of registry.awaitingCredential) {
      const arrived =
         (entry.lacked.embedding && !now.embedding) ||
         (entry.lacked.llm && !now.llm);
      if (!arrived) continue;
      const pkg = entry.pkg.deref();
      const args = { ...entry, registry, pkg: pkg as Package };
      if (!pkg || !stillServed(args)) {
         registry.awaitingCredential.delete(key);
         continue;
      }
      const state = registry.engineStates.get(pkg);
      // A build or rebuild in flight records what it lacked when it lands.
      if (state?.status === "building") continue;
      if (state?.status === "ready" && state.rebuilding) continue;
      registry.awaitingCredential.delete(key);
      logger.info(
         "[get_context fcj] A credential file now holds a key; building the search index again",
         {
            environmentName: entry.environmentName,
            packageName: entry.packageName,
         },
      );
      if (state?.status === "ready") {
         rebuildBehind(args, state);
         continue;
      }
      registry.engineStates.delete(pkg);
      kickFcjBuild(args);
   }
   watchCredentialFiles(registry);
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
   const state = registry.engineStates.get(pkg);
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
      // Every searched node (one that is not a folded copy) wants a row.
      totalEntities: [...index.catalog.nodes.values()].filter((n) => !n.copyOf)
         .length,
      embeddedEntities: index.vectors.size,
   };
}

/** When the package's vectors were last written, as ISO 8601; undefined before any were. */
export function fcjLastSyncedAtOf(
   registry: RetrievalRegistry,
   pkg: Package,
): string | undefined {
   const state = registry.engineStates.get(pkg);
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
   const state = registry.engineStates.get(pkg);
   if (!state) return { engine: "fcj", status: "indexing" };
   if (state.status === "building") {
      return {
         engine: "fcj",
         status: "indexing",
         startedAt: new Date(state.startedAt).toISOString(),
      };
   }
   if (state.status === "error") {
      return {
         engine: "fcj",
         status: "error",
         lastError: { message: state.message },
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
