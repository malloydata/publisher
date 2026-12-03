// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A ranked get_context request answered by find, connect, judge: the only
 * engine for a request with search text. A listing (no search text) is
 * answered from the package's entity index in get_context_tool.ts.
 *
 *   find (Stage 1)    per target, the N best nodes of the whole catalog
 *   connect (Stage 2) the sources the judge is shown: a list of every
 *                     target's best candidates grouped by source (the
 *                     default), or the few sources whose reach explains the
 *                     targets together
 *   judge (Stage 3)   one model call picks what to return
 *
 * Each stage is timed and traced, so the
 * `X-Publisher-Retrieval-Trace: summary` header gives a block of stage rows,
 * and `full` adds what each stage kept and why.
 *
 * The stages return the complete result, and only the response is paged
 * (pages.ts): a result longer than one page carries `next_offset`, and a
 * call with the same arguments and that `offset` gets the next page of the
 * same held result, with no stage run again. When the held result is gone
 * (held 10 minutes, or the index was rebuilt), the stages run again and a
 * warning says the page is from a new run.
 */

import { sourceContextKey } from "../model/package_entities";
import {
   EMBEDDING_QUERY_TIMEOUT_MS,
   embeddingConfigured,
   embeddingCredential,
   getEmbeddingProvider,
} from "../llm/embedding_provider";
import {
   type CredentialStatus,
   isKeyRefusal,
   NoCredentialError,
} from "../llm/credential_file";
import type {
   CatalogDatabase,
   EnvironmentPeek,
   PackageLookup,
} from "../../service/environment_ports";
import {
   alsoLikelyOn,
   fcjSettingsOf,
} from "../../service/package_retrieval_settings";
import { logger } from "../../logger";
import { settings } from "../../settings";
import type { ChatModel } from "../llm/types";
import { LlmMeter } from "../llm/llm_calls";
import { skillsFor } from "./response";
import {
   searchAnswer,
   searchFailure,
   type SearchResult,
   type PackageIndex,
   type ResolvedRequest,
} from "../model/types";
import { alsoLikelyFields, type AlsoLikelyField } from "./also_likely";
import { dateRangeFields } from "./date_range";
import type { CatalogNode } from "../model/catalog";
import {
   fcjJudgeChat,
   fcjStateOf,
   fcjVectorProgressOf,
   kickFcjBuild,
   startBuildsAwaitingCredential,
} from "../index/engine_state";
import type { FcjState } from "../index/fcj_state";
import {
   find,
   KINDS_BY_FIND_TARGET,
   type FindResult,
   type FindTarget,
} from "./find";
import type { AccessIdentity } from "../../service/access_record";
import type { FcjIndex } from "../index/index_build";
import { callerKeyOf, lockedSourcesFor } from "../index/values_index";
import { connect, type ConnectResult } from "./connect";
import type { RetrievalRegistry } from "../registry";
import { dropBesideRoutes, dropTwins, judge, type JudgeVerdict } from "./judge";
import { FCJ_RESULT_TTL_MS, type HeldResult } from "./held_results";
import { FCJ_MAX_CHARS } from "../../constants";
import { FCJ_RESERVE_CHARS, pageAt, resultKey } from "./pages";
import { respond } from "./respond";
import { valueFetcherFor } from "./values";
import { optionId, routesOf } from "./routes";
import { toUnit } from "../index/vectors";
import { phraseCheckerOf } from "./split";
import {
   capItemPicks,
   forConnect,
   fusedFound,
   mergeConnected,
   mergeVerdicts,
   planSplit,
   splitTrace,
   type SplitPlan,
} from "./split_targets";

/** Whether the package behind `index` uses a phrase as written (split.ts), memoized per index. */
function knownPhraseOf(
   index: FcjIndex,
   phraseCheckers: RetrievalRegistry["phraseCheckers"],
): (phrase: string) => boolean {
   let check = phraseCheckers.get(index);
   if (!check) {
      check = phraseCheckerOf(
         [...index.catalog.nodes.values()].flatMap((n) => [n.name, n.doc]),
      );
      phraseCheckers.set(index, check);
   }
   return check;
}

export type TraceMode = "none" | "summary" | "full";

/**
 * `PUBLISHER_MCP_TRACE=retrieval` writes each ranked call's stage summary to
 * the server log, one line per call, and adds nothing to any response.
 */
function traceToLog(): boolean {
   return settings.get("mcp.trace") === "retrieval";
}

/** One row of the stage trace. */
interface StageRow {
   name: string;
   status: "ran" | "skipped" | "failed";
   ms: number;
   in: number;
   out: number;
   llm_calls: number;
   tokens: { input: number; output: number };
}

/** The targets the engine works on, from the resolved request, in the caller's order. */
function findTargetsOf(request: ResolvedRequest): FindTarget[] {
   const targets: FindTarget[] = [
      ...request.searches.map((s) => ({
         index: s.targetIndex,
         type: s.targetType as FindTarget["type"],
         text: s.text,
         kinds: KINDS_BY_FIND_TARGET[s.targetType as FindTarget["type"]],
      })),
      ...request.valueSearches.map((s) => ({
         index: s.targetIndex,
         type: "dimensional_value" as const,
         text: s.text,
         kinds: KINDS_BY_FIND_TARGET.dimensional_value,
      })),
   ];
   return targets.sort((a, b) => a.index - b.index);
}

/** Whether a node survives the request's model, source and entity scope. */
export function inScope(
   request: ResolvedRequest,
   /**
    * Sources this request may not see, by sourceContextKey: the deny-all
    * sources, plus those whose lock cannot admit the caller's givens
    * (get_context_tool.ts). The index is built once per package, so a
    * caller's lock is applied here, before find, connect and the judge.
    */
   dropped: ReadonlySet<string> = new Set(),
) {
   return (node: CatalogNode): boolean => {
      if (
         dropped.size > 0 &&
         node.modelPaths.some((mp) =>
            dropped.has(sourceContextKey(mp, node.source)),
         )
      ) {
         return false;
      }
      if (request.modelPath && !node.modelPaths.includes(request.modelPath)) {
         return false;
      }
      if (request.sourceName && node.source !== request.sourceName)
         return false;
      if (
         request.entityName &&
         node.kind !== "source" &&
         node.name !== request.entityName
      ) {
         return false;
      }
      return true;
   };
}

/**
 * Embed every target's text in one call. An empty map with no provider.
 */
async function embedTargets(
   index: FcjIndex,
   targets: readonly FindTarget[],
): Promise<Map<number, Float32Array>> {
   const queries = new Map<number, Float32Array>();
   const provider = index.provider;
   if (!provider || targets.length === 0) return queries;
   const vectors = await provider.embedBatch(
      targets.map((t) => (provider.queryPrefix ?? "") + t.text),
      EMBEDDING_QUERY_TIMEOUT_MS,
   );
   targets.forEach((t, i) => queries.set(t.index, toUnit(vectors[i])));
   return queries;
}

/** The find stage's part of the full trace. */
export function findTrace(index: FcjIndex, results: readonly FindResult[]) {
   return results.map((r) => ({
      target_index: r.target.index,
      target_type: r.target.type,
      text: r.target.text,
      lists: r.lists,
      value_phrases: r.valuePhrases,
      ...(r.meaningPhrases.length > 0
         ? { meaning_phrases: r.meaningPhrases }
         : {}),
      candidates: r.candidates.map((c, rank) => {
         const node = index.catalog.nodes.get(c.key)!;
         return {
            rank: rank + 1,
            id: node.id,
            key: c.key,
            score: Math.round(c.score * 1e6) / 1e6,
            ranks: c.ranks,
            ...(c.cosine !== undefined
               ? { cosine: c.cosine, facet: c.facet }
               : {}),
            ...(c.bm25 !== undefined ? { bm25: c.bm25 } : {}),
            ...(c.values
               ? { values: c.values.slice(0, 3).map((v) => v.value) }
               : {}),
            routes: routesOf(index.catalog, node),
         };
      }),
   }));
}

/** How long one `get_context` search may run before its targets are answered as unresolved. */
const FCJ_REQUEST_DEADLINE_MS = 90_000;
export type FcjQueryArgs = {
   /** Aborted when the deadline passes or the client cancels; set by runFcjQuery. */
   signal?: AbortSignal;
   /** Aborted when the MCP client cancels the call. */
   clientSignal?: AbortSignal;
   request: ResolvedRequest;
   /** Retrieval's state: index builds, held pages, the chat model, value lookups. */
   registry: RetrievalRegistry;
   environmentStore: PackageLookup & Partial<EnvironmentPeek>;
   /** Where a search that starts an index build has it write. */
   catalog: CatalogDatabase;
   pkgIndex: PackageIndex;
   warnings: string[];
   traceMode: TraceMode;
   /** Who asked, for the access record of each gated value lookup. */
   identity?: AccessIdentity;
};

/**
 * Answer a ranked request within {@link FCJ_REQUEST_DEADLINE_MS}. A search
 * that runs out of time answers every target as unresolved, with a warning
 * naming the narrower scope to retry with; it never falls back to a cheaper
 * search. At the deadline, or when the client cancels the call, the search is
 * aborted: its judge calls are cancelled and no gated value lookup starts, so
 * a client's retry does not queue behind work nobody will read. (The
 * embedding of the search text and a lookup already running finish on their
 * own.)
 */
export async function runFcjQuery(args: FcjQueryArgs): Promise<SearchResult> {
   return withModels(args, await runFcjQueryInTime(args));
}

/**
 * The answer with `retrieval_model` and `judge_model` beside `retrieval`, so a
 * caller comparing two answers can tell whether the same models made them.
 * A payload with no `retrieval` (none here today) is left alone.
 */
function withModels(args: FcjQueryArgs, result: SearchResult): SearchResult {
   const payload = result.payload;
   if (!("retrieval" in payload)) return result;
   const retrievalModel = retrievalModelOf(args);
   const judgeModel =
      payload.retrieval_stage === "judge"
         ? "failed"
         : typeof payload.judge_model === "string"
           ? payload.judge_model
           : judgeModelInForce(args.registry, args.pkgIndex);
   // Inserted after the retrieval fields, so key order stays readable.
   const out: Record<string, unknown> = {};
   const after = ["retrieval", "retrieval_reason", "retrieval_progress"];
   const last = Math.max(
      ...after.map((key) => Object.keys(payload).indexOf(key)),
   );
   Object.entries(payload).forEach(([key, value], i) => {
      out[key] = value;
      if (i === last) {
         if (retrievalModel) out.retrieval_model = retrievalModel;
         out.judge_model = judgeModel;
      }
   });
   return { ...result, payload: out };
}

/**
 * The embedding model and its width, as `model@width`: the width asked for,
 * else the width of the vectors the index holds. Undefined with no embedding
 * provider.
 */
function retrievalModelOf(args: FcjQueryArgs): string | undefined {
   if (!embeddingConfigured()) return undefined;
   const state = fcjStateOf(args.registry, args.pkgIndex.pkg);
   const index = state?.status === "ready" ? state.index : undefined;
   let provider = index?.provider ?? null;
   if (!provider) {
      try {
         provider = getEmbeddingProvider();
      } catch {
         return undefined;
      }
   }
   if (!provider) return undefined;
   const dims = index?.report.vectors.dims;
   const width = provider.dimensions ?? (dims && dims > 0 ? dims : undefined);
   return width === undefined ? provider.model : `${provider.model}@${width}`;
}

/**
 * The judge model a search of this package uses now, as `provider/model`, or
 * `off` when no judge runs: the package turned it off, no LLM is configured,
 * or the LLM's credential file holds no key now.
 */
function judgeModelInForce(
   registry: RetrievalRegistry,
   pkgIndex: PackageIndex,
): string {
   const settings = fcjSettingsOf(pkgIndex.pkg.getRetrievalSettings?.());
   if (settings.judge === false) return "off";
   const llm = registry.chat.settings();
   if (!llm || !registry.chat.live()) return "off";
   return `${llm.provider}/${settings.judgeLlm?.model ?? llm.model}`;
}

/**
 * What a search answers for the embedding credential file now: null when
 * there is no file or it holds a key; `lexical` with the file's reason when it
 * says there is no key for now; `error` when it is missing, unreadable, or
 * holds no key and no reason.
 */
function credentialAnswer(
   status: CredentialStatus | undefined,
): { retrieval: "lexical" | "error"; reason: string } | null {
   if (!status || status.state === "live") return null;
   if (status.state === "withheld") {
      return { retrieval: "lexical", reason: status.reason };
   }
   return { retrieval: "error", reason: "no-credential" };
}

/** The error answer when the embedding credential file holds no usable key. */
function noCredentialFailure(): SearchResult {
   return searchFailure(
      {
         message:
            "The embedding provider has no key: the file named by retrieval.embedding.credentialFile is missing, cannot be read, or holds no key.",
         suggestions: [
            "The operator should write the key to the credential file; the next search reads it, with no restart.",
         ],
      },
      { sources: [], retrieval: "error", retrieval_reason: "no-credential" },
   );
}

async function runFcjQueryInTime(args: FcjQueryArgs): Promise<SearchResult> {
   // Already cancelled: start no search for an answer nobody reads.
   if (args.clientSignal?.aborted) return cancelledResult(args);
   const ms = args.registry.searchDeadlineMs ?? FCJ_REQUEST_DEADLINE_MS;
   const controller = new AbortController();
   const search = runFcjSearch({ ...args, signal: controller.signal });
   // Once it is abandoned nobody awaits it; a later failure is not unhandled.
   search.catch(() => undefined);
   let timer: ReturnType<typeof setTimeout> | undefined;
   const late = new Promise<"late">((resolve) => {
      timer = setTimeout(() => resolve("late"), ms);
   });
   const client = args.clientSignal;
   let onCancel: (() => void) | undefined;
   const cancelled = new Promise<"cancelled">((resolve) => {
      onCancel = () => resolve("cancelled");
      if (client?.aborted) onCancel();
      else client?.addEventListener("abort", onCancel, { once: true });
   });
   let out: Awaited<typeof search> | "late" | "cancelled";
   try {
      out = await Promise.race([search, late, cancelled]);
      if (out !== "late" && out !== "cancelled") return out;
   } finally {
      clearTimeout(timer);
      if (onCancel) client?.removeEventListener("abort", onCancel);
   }
   if (out === "cancelled") {
      controller.abort(new Error("the get_context call was cancelled"));
      return cancelledResult(args);
   }
   controller.abort(new Error("the get_context search ran out of time"));
   return unansweredResult(
      args,
      `The search ran out of time after ${ms / 1000} seconds, so no target was answered. Search again with a narrower scope: name the source in scopes[].source, and for a value its field in scopes[].entity_name, or send fewer targets.`,
   );
}

function cancelledResult(args: FcjQueryArgs): SearchResult {
   return unansweredResult(
      args,
      "The call was cancelled before the search finished, so no target was answered.",
   );
}

/** Every target answered as unresolved, with `warning` saying why. */
function unansweredResult(args: FcjQueryArgs, warning: string): SearchResult {
   const state = fcjStateOf(args.registry, args.pkgIndex.pkg);
   const index = state?.status === "ready" ? state.index : undefined;
   return searchAnswer({
      sources: [],
      ranking: "relevance" as const,
      total_available: 0,
      returned: 0,
      retrieval:
         index && index.vectors.size > 0
            ? ("semantic" as const)
            : ("lexical" as const),
      clusters: [],
      unresolved_targets: findTargetsOf(args.request).map((t) => ({
         target_index: t.index,
         target_type: t.type,
         search_text: t.text,
      })),
      ...skillsFor({ pkgIndex: args.pkgIndex }),
      warnings: [...args.warnings, warning],
   });
}

async function runFcjSearch(args: FcjQueryArgs): Promise<SearchResult> {
   const { request, registry, environmentStore, catalog, pkgIndex, traceMode } =
      args;
   const pkg = pkgIndex.pkg;
   // A key that arrived since the last call starts the builds waiting on it.
   startBuildsAwaitingCredential(registry);
   let credential = credentialAnswer(embeddingCredential());
   if (credential?.retrieval === "error") return noCredentialFailure();
   const state = fcjStateOf(registry, pkg);
   // Starts a build when there is none, and on a ready index rebuilds one
   // whose value reads failed once its cool-down is over; otherwise a no-op.
   kickFcjBuild({
      registry,
      environmentStore,
      catalog,
      environmentName: request.environmentName,
      packageName: request.packageName,
      pkg,
   });
   if (state?.status !== "ready") return unreadyAnswer(args, state);
   const index = state.index;
   // An index with no vectors while the file holds a key: built under a key
   // the provider refused, or before the key arrived and being built again
   // now. It answers lexically meanwhile, and says which.
   if (
      !credential &&
      index.provider === null &&
      embeddingCredential()?.state === "live"
   ) {
      credential = {
         retrieval: "lexical",
         reason: state.rebuilding ? "indexing" : "key-refused",
      };
   }
   // How far the vectors being built behind this index have got.
   const progress =
      credential?.reason === "indexing" && state.rebuildProgress
         ? {
              embedded: state.rebuildProgress.embeddedRows,
              total: state.rebuildProgress.totalRows,
           }
         : undefined;
   const held = registry.heldResults;
   const key = resultKey(request);
   const leading = [...args.warnings];
   if (request.offset > 0) {
      const kept = held.get(key, index);
      if (kept) {
         return pageResponse({
            pkgIndex,
            result: kept,
            request,
            leading,
            traceMode,
            ...(progress ? { progress } : {}),
         });
      }
      leading.push(
         `No held result matched this offset, so the search ran again. A result is held for ${FCJ_RESULT_TTL_MS / 60_000} minutes, for the same arguments and givens only. This page is from the new run and can differ from pages you already have; for a consistent set, start again without offset.`,
      );
   }
   const settings = fcjSettingsOf(pkg.getRetrievalSettings?.());
   const stages: StageRow[] = [];
   const targets = findTargetsOf(request);
   const allow = inScope(request, pkgIndex.droppedSources);
   // `splitBundles`: a list target is also searched item by item.
   const plan: SplitPlan | undefined = settings.splitBundles
      ? planSplit(
           targets,
           settings.listTopK,
           knownPhraseOf(index, registry.phraseCheckers),
        )
      : undefined;
   const split = plan && plan.items.size > 0 ? plan : undefined;
   const searched = split ? split.targets : targets;

   // Stage 1.
   let started = performance.now();
   let queries = new Map<number, Float32Array>();
   const valueMeaning = settings.values && settings.valueEmbeddings;
   try {
      // With no key for now the search is lexical and says why.
      if (embeddingConfigured() && !credential) {
         queries = await embedTargets(index, searched);
      }
   } catch (error) {
      if (isKeyRefusal(error) && embeddingCredential() !== undefined) {
         // The file lost its key between the check above and the call
         // (NoCredentialError), or the provider refused the key it holds: a
         // gateway that deletes a key answers 401 until the file is cleared.
         // A file that says "no key for now" makes this search lexical, as
         // the check above would have; any other change is the no-key error.
         credential =
            error instanceof NoCredentialError
               ? credentialAnswer(error.status)
               : { retrieval: "lexical", reason: "key-refused" };
         if (credential?.retrieval !== "lexical") return noCredentialFailure();
      } else {
         logger.warn(
            "[get_context fcj] The search text could not be embedded",
            { error: error instanceof Error ? error.message : String(error) },
         );
         return searchFailure(
            {
               message: `The embedding provider failed to embed the search text: ${error instanceof Error ? error.message : String(error)}`,
               suggestions: ["Try again in a minute."],
            },
            {
               sources: [],
               retrieval: "error",
               retrieval_reason: "provider-error",
            },
         );
      }
   }
   const callerKey = callerKeyOf(
      index.catalog,
      request.givens,
      await lockedSourcesFor(index.catalog, request.givens, (path) =>
         pkg.getModel?.(path),
      ),
   );
   const foundAll = withPinnedDimensions(
      index,
      find({
         index,
         targets: searched,
         queries,
         ...(valueMeaning ? { valueMeaning } : {}),
         perTarget: settings.perTarget,
         keyword: settings.keyword,
         values: settings.values,
         allow,
         unionTopK: settings.connect === "list" ? settings.listUnion : 0,
         callerKey,
      }),
      request,
      allow,
   );
   // The caller's targets' lists (a split one fused with its items') and the
   // lists connect reads (each item's cut to its cap).
   const found = split ? fusedFound(split, foundAll) : foundAll;
   const foundForConnect = split ? forConnect(split, foundAll) : foundAll;
   const gatedWarning = gatedValueWarning(index, request, targets, allow);
   stages.push({
      name: "find",
      status: "ran",
      ms: Math.round(performance.now() - started),
      in: searched.length,
      out: foundAll.reduce((n, r) => n + r.candidates.length, 0),
      llm_calls: 0,
      tokens: { input: 0, output: 0 },
   });

   // Stage 2.
   started = performance.now();
   const connectedAll = connect({
      index,
      found: foundForConnect,
      queries,
      ...(valueMeaning ? { valueMeaning } : {}),
      settings,
      allow,
      callerKey,
   });
   stages.push({
      name: "connect",
      status: "ran",
      ms: Math.round(performance.now() - started),
      in: foundForConnect.reduce((n, r) => n + r.candidates.length, 0),
      out: connectedAll.clusters.length,
      llm_calls: 0,
      tokens: { input: 0, output: 0 },
   });

   // Stage 3.
   const judged = await judgeStage({
      args,
      index,
      settings,
      searched,
      split,
      foundAll,
      connectedAll,
      stages,
   });
   if ("failure" in judged) return judged.failure;
   const judgeKeyRefused = judged.keyRefused === true;
   const { chat } = judged;
   let verdicts = judged.verdicts;

   // A split target's items fold back into it: respond and the response see
   // only the caller's targets.
   const itemVerdicts = verdicts;
   if (split) verdicts = mergeVerdicts(split, verdicts);
   const connected = split ? mergeConnected(split, connectedAll) : connectedAll;

   // "Also likely" fields: after the judge only, since they read its picks
   // and its notes.
   const judgeRan = stages.some(
      (s) => s.name === "judge" && s.status === "ran",
   );
   const alsoLikely =
      judgeRan && alsoLikelyOn(settings)
         ? alsoLikelyFields({
              index,
              found,
              connected,
              verdicts,
              twins: settings.alsoLikelyTwins ?? 2,
              ignoreAbsence: split !== undefined,
           })
         : [];
   // The "date or time range" rule: after the judge and "also likely",
   // since it reads which measures came back.
   const dateRange =
      judgeRan && settings.dateRange
         ? dateRangeFields({
              index,
              texts: targets.map((t) => t.text),
              verdicts,
              alsoLikely,
           })
         : [];

   started = performance.now();
   const answer = await respond({
      index,
      request,
      pkgIndex,
      connected,
      verdicts,
      targets,
      environmentStore,
      valueFetcher: valueFetcherFor(registry),
      alsoLikely: [...alsoLikely, ...dateRange],
      ...(args.signal ? { signal: args.signal } : {}),
      ...(args.identity ? { identity: args.identity } : {}),
   });
   stages.push({
      name: "respond",
      status: "ran",
      ms: Math.round(performance.now() - started),
      in: verdicts.reduce((n, v) => n + v.picks.length, 0),
      out: answer.sources.length,
      llm_calls: 0,
      tokens: { input: 0, output: 0 },
   });
   const result: HeldResult = {
      cards: answer.sources,
      // Embedding closeness ranked only if the targets were embedded and the
      // index has vectors to compare them with.
      retrieval:
         queries.size > 0 && index.vectors.size > 0 ? "semantic" : "lexical",
      ...(credential ? { retrieval_reason: credential.reason } : {}),
      ...(judgeKeyRefused ? { judgeKeyRefused: true as const } : {}),
      clusters: answer.clusters,
      ...(answer.coverage ? { coverage: answer.coverage } : {}),
      unresolved_targets: answer.unresolved_targets,
      warnings: [
         ...(gatedWarning ? [gatedWarning] : []),
         ...(judgeKeyRefused
            ? [
                 "The LLM provider refused the key in the file named by retrieval.llm.credentialFile, so this answer was not judged: every candidate is kept, ranked by search alone.",
              ]
            : []),
         ...answer.warnings,
         ...(answer.unresolved_targets.length > 0
            ? [
                 `No source in this package answered ${answer.unresolved_targets.length} target(s); see unresolved_targets. Rephrase them, ask the user, or answer without them.`,
              ]
            : []),
      ],
   };
   return pageResponse({
      pkgIndex,
      result,
      request,
      leading,
      traceMode,
      ...(progress ? { progress } : {}),
      stages,
      // Held only when there is a page to come back for.
      hold: (paged) => {
         if (paged) held.set(key, index, result);
      },
      ...(traceMode === "full"
         ? {
              full: {
                 fcj: fullTrace({
                    index,
                    found,
                    foundAll,
                    split,
                    itemVerdicts,
                    connected,
                    chat,
                    verdicts,
                    alsoLikely,
                    dateRange,
                    settings,
                 }),
              },
           }
         : {}),
   });
}

/** The answer while the index is not ready: an error after a failed build, otherwise "indexing". */
function unreadyAnswer(
   args: FcjQueryArgs,
   state: FcjState | undefined,
): SearchResult {
   if (state?.status === "error") {
      return searchFailure(
         {
            message: `The fcj search index for this package could not be built: ${state.message}`,
            suggestions: [
               "Ask again in a minute; the build is retried by the next question after a short cool-down.",
               "The operator should read the server log.",
            ],
         },
         {
            sources: [],
            retrieval: "error",
            retrieval_reason: "unavailable",
         },
      );
   }
   const progress = fcjVectorProgressOf(args.registry, args.pkgIndex.pkg);
   return searchAnswer({
      sources: [],
      ranking: "relevance" as const,
      total_available: 0,
      returned: 0,
      retrieval: "indexing",
      // Vector rows written so far, of the rows the build embeds.
      retrieval_progress: {
         embedded: progress.embeddedRows,
         total: progress.totalRows,
      },
      ...skillsFor({ pkgIndex: args.pkgIndex }),
      warnings: [
         ...args.warnings,
         "This package's search index is still being built, so there are no results yet. Nothing is wrong: ask the same question again in a few seconds. A request with no search_text (a listing) works now.",
      ],
   });
}

/**
 * Stage 3: the judge picks from each cluster, then the route, twin and item
 * caps apply. Skipped, keeping every candidate, with no LLM, with the judge
 * off, or with no cluster. Pushes its stage row. A judge model that cannot be
 * built, or a judge that fails, is the request's answer (`failure`).
 */
async function judgeStage(stage: {
   args: FcjQueryArgs;
   index: FcjIndex;
   settings: ReturnType<typeof fcjSettingsOf>;
   searched: FindTarget[];
   split: SplitPlan | undefined;
   foundAll: FindResult[];
   connectedAll: ConnectResult;
   stages: StageRow[];
}): Promise<
   | { verdicts: JudgeVerdict[]; chat: ChatModel | null; keyRefused?: true }
   | { failure: SearchResult }
> {
   const {
      args,
      index,
      settings,
      searched,
      split,
      foundAll,
      connectedAll,
      stages,
   } = stage;
   const pkg = args.pkgIndex.pkg;
   const started = performance.now();
   const llm = args.registry.chat;
   const meter = new LlmMeter(llm.settings()?.maxCallsPerRequest ?? null);
   let chat: ChatModel | null = null;
   // With no LLM key for now (a credential file says so), the search is
   // answered unjudged, as with no LLM at all.
   if (settings.judge !== false && llm.settings() && llm.live()) {
      try {
         chat = fcjJudgeChat(args.registry, settings.judgeLlm);
      } catch (error) {
         logger.warn("[get_context fcj] The judge model could not be built", {
            error: error instanceof Error ? error.message : String(error),
         });
         return { failure: judgeFailure(error, stages) };
      }
   }
   let verdicts: JudgeVerdict[];
   const used = meter.snapshot();
   if (chat && connectedAll.clusters.length > 0) {
      try {
         verdicts = await judge({
            index,
            clusters: connectedAll.clusters,
            targets: searched,
            chat: meter.wrap(chat),
            ...(pkg.getRetrievalSettings?.()?.prompts.judge
               ? {
                    instructions:
                       pkg.getRetrievalSettings().prompts.judge!.text,
                 }
               : {}),
            concurrency: Math.max(1, llm.settings()?.concurrency ?? 1),
            listRoutes: settings.listRoutes,
            // Only a request with a list target reads the split rules, so
            // every other request's judge prompt is the same text as before.
            splitRules: split !== undefined,
            itemPicks: settings.splitItemPicks,
            readingsRule: settings.readingsRule,
            ...(args.signal ? { signal: args.signal } : {}),
         });
      } catch (error) {
         // The provider refused the LLM credential file's key (a gateway
         // that deleted it answers 401 until the file is cleared), or the
         // file lost it: answer unjudged, as with no key.
         if (isKeyRefusal(error) && llm.settings()?.credentialFile) {
            logger.warn(
               "[get_context fcj] The LLM provider has no usable key from the credential file; answering without the judge",
               {
                  error: error instanceof Error ? error.message : String(error),
               },
            );
            stages.push({
               name: "judge",
               status: "skipped",
               ms: Math.round(performance.now() - started),
               in: connectedAll.clusters.length,
               out: 0,
               llm_calls: 0,
               tokens: { input: 0, output: 0 },
            });
            return {
               verdicts: unjudged(connectedAll, searched),
               chat: null,
               keyRefused: true,
            };
         }
         logger.warn("[get_context fcj] The judge failed", {
            error: error instanceof Error ? error.message : String(error),
         });
         return { failure: judgeFailure(error, stages) };
      }
      verdicts = dropBesideRoutes(
         verdicts,
         settings.dropRoutesAt,
         (key) => optionId(index.catalog, key),
         new Set(
            foundAll.flatMap((r) =>
               r.candidates
                  .map((c) => index.catalog.nodes.get(c.key)?.id)
                  .filter((id): id is string => id !== undefined),
            ),
         ),
      );
      verdicts = dropTwins(verdicts, settings.twinRule, (key) =>
         index.catalog.nodes.get(key),
      );
      if (split) {
         verdicts = capItemPicks(split, verdicts, settings.splitItemPicks);
      }
      const now = meter.snapshot();
      stages.push({
         name: "judge",
         status: "ran",
         ms: Math.round(performance.now() - started),
         in: connectedAll.clusters.length,
         out: verdicts.reduce((n, v) => n + v.picks.length, 0),
         llm_calls: now.calls - used.calls,
         tokens: {
            input: now.inputTokens - used.inputTokens,
            output: now.outputTokens - used.outputTokens,
         },
      });
   } else {
      verdicts = unjudged(connectedAll, searched);
      stages.push({
         name: "judge",
         status: "skipped",
         ms: 0,
         in: connectedAll.clusters.length,
         out: verdicts.reduce((n, v) => n + v.picks.length, 0),
         llm_calls: 0,
         tokens: { input: 0, output: 0 },
      });
   }

   return { verdicts, chat };
}

/** The `full` trace's `fcj` block: what each stage kept. */
function fullTrace(t: {
   index: FcjIndex;
   found: FindResult[];
   foundAll: FindResult[];
   split: SplitPlan | undefined;
   itemVerdicts: JudgeVerdict[];
   connected: ConnectResult;
   chat: ChatModel | null;
   verdicts: JudgeVerdict[];
   alsoLikely: AlsoLikelyField[];
   dateRange: AlsoLikelyField[];
   settings: ReturnType<typeof fcjSettingsOf>;
}) {
   const {
      index,
      found,
      foundAll,
      split,
      itemVerdicts,
      connected,
      chat,
      verdicts,
      alsoLikely,
      dateRange,
      settings,
   } = t;
   return {
      find: findTrace(index, found),
      ...(split
         ? {
              split: splitTrace(split, foundAll, itemVerdicts, (k) =>
                 optionId(index.catalog, k),
              ),
           }
         : {}),
      connect: connectTrace(index, connected),
      ...(chat ? { judge_model: `${chat.provider}/${chat.model}` } : {}),
      judge: verdicts.map((v) => ({
         cluster: v.cluster,
         picks: v.picks.map((p) => ({
            target_index: p.target,
            // A picked route has the id it has on the joining source.
            ids: p.keys.map((k) => optionId(index.catalog, k)),
            ...(p.reason ? { reason: p.reason } : {}),
            ...(p.droppedRoutes
               ? {
                    dropped_routes: p.droppedRoutes.map((k) =>
                       optionId(index.catalog, k),
                    ),
                 }
               : {}),
            ...(p.best ? { best: optionId(index.catalog, p.best) } : {}),
            ...(p.readings ? { readings: true } : {}),
            ...(p.droppedTwins
               ? {
                    dropped_twins: p.droppedTwins.map((k) =>
                       optionId(index.catalog, k),
                    ),
                 }
               : {}),
         })),
         caveats: v.caveats,
         ...(v.routeOptions !== undefined
            ? { route_options: v.routeOptions }
            : {}),
         ...(v.jsonRepaired ? { json_repaired: true } : {}),
      })),
      also_likely: alsoLikely.map((a) => ({
         id: a.id,
         rule: a.rule,
         ...(a.of ? { of: a.of } : {}),
         reason: a.reason,
      })),
      // Fields the "date or time range" rule added (dateRange).
      ...(settings.dateRange
         ? {
              date_range: dateRange.map((a) => ({
                 id: a.id,
                 of: a.of,
                 reason: a.reason,
              })),
           }
         : {}),
   };
}

/**
 * One page of a complete result, in the card shape of a listing plus
 * `next_offset` when more pages remain. `total_available` counts every card
 * of the result. The clusters, coverage and unresolved targets describe the
 * whole result and ride on every page. A page served from a held result
 * runs no stage, so its trace has only the page row.
 */
function pageResponse(args: {
   pkgIndex: PackageIndex;
   result: HeldResult;
   request: ResolvedRequest;
   /** The request's warnings, ahead of the result's own. */
   leading: string[];
   traceMode: TraceMode;
   stages?: StageRow[];
   full?: unknown;
   hold?: (paged: boolean) => void;
   /** For a lexical answer while vectors are built: how far they have got. */
   progress?: { embedded: number; total: number };
}): SearchResult {
   const { result, request, traceMode } = args;
   const started = performance.now();
   const total = result.cards.length;
   const page = pageAt(result.cards, request.offset, {
      maxChars: FCJ_MAX_CHARS,
      reserveChars: FCJ_RESERVE_CHARS,
      limit: request.limit,
   });
   args.hold?.(page.nextOffset !== undefined);
   const stages: StageRow[] = [
      ...(args.stages ?? []),
      {
         name: "page",
         status: "ran",
         ms: Math.round(performance.now() - started),
         in: total,
         out: page.cards.length,
         llm_calls: 0,
         tokens: { input: 0, output: 0 },
      },
   ];
   const first = request.offset + 1;
   const last = request.offset + page.cards.length;
   const warnings = [
      ...args.leading,
      ...result.warnings,
      ...(page.nextOffset !== undefined
         ? [
              `This page holds sources ${first} to ${last} of ${total}; nothing was cut from the result. For the rest, call get_context again with the same arguments and offset: ${page.nextOffset} (next_offset), until a response has no next_offset.`,
           ]
         : []),
      ...(request.offset > 0 && page.cards.length === 0
         ? [
              `offset ${request.offset} is past the end of this result, which has ${total} source(s).`,
           ]
         : []),
      ...(page.trimmed > 0
         ? [
              `One source card is larger than a page by itself, so ${page.trimmed} of its descriptions were shortened (marked …). Every picked field is still on it.${page.oversized ? ` It is still over ${FCJ_MAX_CHARS} characters.` : ""}`,
           ]
         : []),
   ];
   if (traceToLog()) {
      logger.info("[MCP Tool getContext] Retrieval trace", {
         environmentName: request.environmentName,
         packageName: request.packageName,
         retrieval_trace: { engine: "fcj", stages },
      });
   }
   return searchAnswer({
      sources: page.cards,
      ranking: "relevance" as const,
      total_available: total,
      returned: page.cards.length,
      ...(page.nextOffset !== undefined
         ? { next_offset: page.nextOffset }
         : {}),
      retrieval: result.retrieval,
      ...(result.retrieval_reason
         ? { retrieval_reason: result.retrieval_reason }
         : {}),
      ...(args.progress ? { retrieval_progress: args.progress } : {}),
      ...(result.judgeKeyRefused ? { judge_model: "off" } : {}),
      engine: "fcj",
      clusters: result.clusters,
      ...(result.coverage ? { coverage: result.coverage } : {}),
      unresolved_targets: result.unresolved_targets,
      ...skillsFor({ pkgIndex: args.pkgIndex }),
      ...(warnings.length > 0 ? { warnings } : {}),
      ...(traceMode !== "none"
         ? { retrieval_trace: { engine: "fcj", stages } }
         : {}),
      ...(traceMode === "full" && args.full
         ? { retrieval_trace_full: args.full }
         : {}),
   });
}

/**
 * The column-known value search: a `dimensional_value` target on a request
 * whose scope pins one dimension (`scopes[].entity_name`) is that dimension,
 * whether or not the value index holds its values. A gated source's values
 * are never in the index, so this is the only way its dimension becomes a
 * candidate; respond then reads its values through the query path with the
 * caller's givens.
 */
export function withPinnedDimensions(
   index: FcjIndex,
   found: FindResult[],
   request: ResolvedRequest,
   allow: (node: CatalogNode) => boolean,
): FindResult[] {
   if (!request.entityName) return found;
   return found.map((r) => {
      if (r.target.type !== "dimensional_value" || r.candidates.length > 0) {
         return r;
      }
      const pinned = [...index.catalog.nodes.values()].filter(
         (n) => n.kind === "dimension" && !n.joinPath && allow(n),
      );
      return {
         ...r,
         candidates: pinned.map((n) => ({
            key: n.key,
            score: 1 / 61,
            ranks: {},
         })),
      };
   });
}

/**
 * The warning when a value target was searched without a pinned dimension
 * and the scope holds gated sources: their values were not searched.
 */
export function gatedValueWarning(
   index: FcjIndex,
   request: ResolvedRequest,
   targets: readonly FindTarget[],
   allow: (node: CatalogNode) => boolean,
): string | undefined {
   if (request.entityName) return undefined;
   if (!targets.some((t) => t.type === "dimensional_value")) return undefined;
   const gated = [...index.catalog.sources.values()]
      .filter((s) => s.gated && allow(s.node))
      .map((s) => s.name);
   if (gated.length === 0) return undefined;
   return `The values of ${gated.length} source(s) with an access gate were not searched (${gated.slice(0, 5).join(", ")}${gated.length > 5 ? ", ..." : ""}). To search one, scope the target to its dimension (scopes[].source and entity_name) and send the givens its gate needs.`;
}

/** Candidates a cluster returns per covered target when no judge picks. */
function unjudgedPicks(type: FindTarget["type"] | undefined): number {
   if (type === "measure") return 2;
   if (type === "dimension") return 5;
   return 3;
}

/**
 * The verdicts when no judge runs (`retrieval.fcj.judge: false`, or no LLM):
 * each cluster answers each target it covers with its best few in-cluster
 * candidates, and names no caveat.
 */
export function unjudged(
   connected: ConnectResult,
   targets: readonly FindTarget[],
): JudgeVerdict[] {
   const typeOf = new Map(targets.map((t) => [t.index, t.type]));
   return connected.clusters.map((cluster) => ({
      cluster: cluster.home,
      picks: cluster.covers.map((t) => ({
         target: t,
         keys: (cluster.candidates.get(t) ?? [])
            .slice(0, unjudgedPicks(typeOf.get(t)))
            .map((c) => c.key),
      })),
      caveats: [],
   }));
}

/** The error result when the judge failed after the provider's retries. */
function judgeFailure(error: unknown, stages: StageRow[]) {
   const reason = error instanceof Error ? error.message : String(error);
   return searchFailure(
      {
         message: `get_context failed in the judge step: ${reason}`,
         suggestions: [
            "Ask the same question again; a timeout or a malformed model reply is often transient.",
            "If it keeps failing, the operator should check the LLM settings (retrieval.llm in publisher.config.json) and the server log. To search without the judge, set the package's retrieval.fcj.judge to false in publisher.json.",
         ],
      },
      {
         sources: [],
         retrieval: "error",
         retrieval_reason: "llm-stage-failed",
         retrieval_stage: "judge",
         retrieval_trace: { engine: "fcj", stages },
      },
   );
}

/** The connect stage's part of the full trace. */
function connectTrace(index: FcjIndex, connected: ConnectResult) {
   const describe = (key: string) => {
      const node = index.catalog.nodes.get(key)!;
      // A folded copy shown in a cluster is also the field it copies.
      const rep = node.copyOf
         ? index.catalog.nodes.get(node.copyOf)
         : undefined;
      return {
         id: node.id,
         key,
         routes: [
            ...routesOf(index.catalog, node),
            ...(rep ? [rep.id, ...routesOf(index.catalog, rep)] : []),
         ],
      };
   };
   return {
      considered: connected.considered.map((s) => ({
         source: s.source,
         score: Math.round(s.score * 1e6) / 1e6,
         covers: s.covers,
         best: Object.fromEntries(
            [...s.best].map(([t, b]) => [
               t,
               { id: index.catalog.nodes.get(b.key)?.id, hops: b.hops },
            ]),
         ),
      })),
      unresolved: connected.unresolved,
      clusters: connected.clusters.map((c) => ({
         home: c.home,
         home_source: index.catalog.sources.get(c.home)?.name,
         score: Math.round(c.score * 1e6) / 1e6,
         covers: c.covers,
         newly_covers: c.newlyCovers,
         twins: c.twins,
         contenders: c.contenders,
         // In a list, `home` is only the anchor; the peers are the sources.
         ...(c.peers
            ? {
                 peers: c.peers.map((p) => ({
                    source: p.source,
                    reaches: p.reaches.map((r) => r.source),
                 })),
              }
            : {}),
         reach: [...c.reach.values()].map((r) => ({
            source: r.source,
            hops: r.hops,
         })),
         candidates: [
            ...[...c.candidates].flatMap(([t, list]) =>
               list.map((x) => ({
                  target_index: t,
                  rank: x.rank,
                  score: Math.round(x.score * 1e6) / 1e6,
                  hops: x.hops,
                  // In the judge's list only by `listUnion`: which find list ranks it high.
                  ...(x.union ? { union: x.union } : {}),
                  ...describe(x.key),
               })),
            ),
            ...c.extras.map((e) => ({ extra: e.reason, ...describe(e.key) })),
         ],
      })),
   };
}
