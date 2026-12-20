// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Box 5, rerank: the model (the box's one outside system) chooses, for each
 * kept source, which of the fields search found on it answer each target,
 * and puts the kept sources in order. It chooses and orders; it never adds a
 * field search did not find.
 *
 * - One PICK call per kept source that holds a hit for a field target (a
 *   `source` target is in no pick call: box 6 serves its hits), all started
 *   together (at most
 *   `retrieval.llm.concurrency` in flight), each shown that one source
 *   (judge.ts, renderPickPrompt). A source keeps its own call's picks, best
 *   first; the call is asked for no reason and no caveat.
 * - One ORDERING call, started with the picks when two or more sources are
 *   kept, shown every kept source's doc, every target (source targets
 *   included) and what search found on it. Its reply orders the sources; a
 *   reply that is late, failed or unusable leaves box 4's order (judge.ts,
 *   orderSources), and then a source target's results are unranked, which
 *   {@link DEGRADED_WARNING} says. A request of source targets alone makes
 *   that one call, or none when one source is kept.
 *
 * Bounded and degrading. Each pick call gets {@link PICK_ATTEMPTS} attempts
 * of {@link RerankBounds.attemptMs} under one stage deadline, and asks about
 * at most {@link TARGETS_PER_PICK_CALL} targets: a source with more is asked
 * in several calls ({@link pickJobs}). A call that fails, is late, or is
 * never sent (the request's call limit) does not drop its source: the
 * targets it was asked about are served that source's own top
 * {@link UNCHECKED_HITS_PER_TARGET} hits, unjudged and marked
 * (`RankedSource.unchecked`), and a warning names the source
 * ({@link leftOutWarnings}). If EVERY pick call fails, the box serves each
 * target's top few hits ({@link unjudged}) on box 4's sources, marked the
 * same way, with a warning ({@link DEGRADED_WARNING}): the request never
 * fails here. (Box 6's field limits apply to this answer too.)
 * The ordering call gets one attempt of {@link RerankBounds.attemptMs}
 * once sent; a reply that has not come by then leaves box 4's order. Every
 * call of the stage, pick or ordering, shares the request's
 * `retrieval.llm.concurrency` slots.
 *
 * `Reranked.ranking` is `search` whenever a ranking call that was due never
 * answered: every pick call, or the ordering call. The order of the sources
 * is then search's.
 *
 * With no model configured, or the package's `retrieval.perSource.judge: false`,
 * the box serves box 4's sources the same way, without that warning: each
 * target whose search matches were cut gets its own warning instead
 * ({@link unjudgedCutWarnings}).
 */

import { DEFAULT_RETRY, type RetryPolicy } from "../../http_retry";
import type { ChatModel } from "../llm/types";
import { parseAndValidate } from "../llm/json";
import { concurrencyGate } from "../llm/llm_calls";
import type { PerSourceIndex } from "../index/index_build";
import type { Target } from "./find";
import { PERIOD_TARGET, type Grouped, type SourceGroup } from "./group";
import { KINDS_BY_TARGET } from "./find";
import {
   judgeMaxTokens,
   judgeOptions,
   orderMaxTokens,
   orderSources,
   orderSystemPrompt,
   pickSystemPrompt,
   renderOrderPrompt,
   renderPickPrompt,
   validateOrder,
   optionNumbersByName,
   validateVerdict,
   valueLabels,
   type JudgePick,
   type OrderOutcome,
} from "./judge";

/** Attempts one pick call gets. */
export const PICK_ATTEMPTS = 2;
/** How long one pick attempt may take with the default `retrieval.llm.timeoutMs`. */
export const PICK_ATTEMPT_MS = 6_000;
/** The stage deadline never passes this, so a request stays inside its own 90 s deadline. */
export const MAX_RERANK_DEADLINE_MS = 60_000;

/** The time box 5 may take. */
export interface RerankBounds {
   /** One pick attempt's limit. */
   attemptMs: number;
   /** The whole stage's limit: every pick call, and the ordering call. */
   deadlineMs: number;
}

/**
 * The bounds under the operator's `retrieval.llm.timeoutMs` (one chat call's
 * limit, 30 s by default). An attempt may take a fifth of it, but never less
 * than {@link PICK_ATTEMPT_MS} and never more than the setting itself: 6 s
 * at the default, 24 s for a slow model given 120 s, 3 s at 3 s. The stage
 * deadline is two attempts' worth (12 s at the default), at most
 * {@link MAX_RERANK_DEADLINE_MS}.
 */
export function rerankBounds(timeoutMs: number): RerankBounds {
   const attemptMs = Math.min(
      timeoutMs,
      Math.max(PICK_ATTEMPT_MS, Math.round(timeoutMs / 5)),
   );
   return {
      attemptMs,
      deadlineMs: Math.min(MAX_RERANK_DEADLINE_MS, PICK_ATTEMPTS * attemptMs),
   };
}

/** Caller-visible: names no internal step, and says how to get what may be missing. */
export const DEGRADED_WARNING =
   "The final ranking step was unavailable, so these results are the top few search matches without it. If a field you need is missing, call get_context again with `scopes` set to its source and one target per missing concept.";

/** Every target served search's top hits, marked unchecked, with {@link DEGRADED_WARNING}. */
function degradedAnswer(
   grouped: Grouped,
   targets: readonly Target[],
   calls: Reranked["calls"],
): Reranked {
   return {
      sources: unjudged(grouped, targets).map((r) => ({
         ...r,
         unchecked: r.picks.map((p) => p.target),
      })),
      mode: "degraded",
      order: "box4",
      ranking: "search",
      calls,
      warnings: [DEGRADED_WARNING],
   };
}

/** One attempt per call here: the attempts are this box's, not the client's retry ladder. */
const ONE_TRY: RetryPolicy = { ...DEFAULT_RETRY, maxAttempts: 1 };

/** One kept source as box 5 serves it. */
export interface RankedSource {
   source: string;
   /** Per target: the fields this source's call picked, best first. */
   picks: JudgePick[];
   /**
    * The targets whose picks here are search's top hits, served unjudged
    * because the call that would have chosen failed or was never sent.
    */
   unchecked?: number[];
}

/** One pick call, for the trace. */
export interface PickCall {
   source: string;
   /** Which of the source's calls, from 1, when its targets took several. */
   batch?: number;
   outcome: "answered" | "failed";
   attempts: number;
   error?: string;
}

/** Box 5's answer. */
export interface Reranked {
   /** Every kept source, in served order. */
   sources: RankedSource[];
   /** `judged`: the calls chose; `unjudged`: no model; `degraded`: every pick call failed. */
   mode: "judged" | "unjudged" | "degraded";
   order: OrderOutcome;
   /**
    * The response's `ranking`: `search` when a ranking call that was due
    * never answered (every pick call, or the ordering call), so the order of
    * the sources is search's; otherwise `relevance`.
    */
   ranking: "relevance" | "search";
   calls: PickCall[];
   warnings: string[];
}

/** How many of a target's top hits are served when no call chose, by target type. */
export const UNJUDGED_HITS: Readonly<Record<string, number>> = {
   measure: 3,
   dimension: 5,
};
const UNJUDGED_HITS_DEFAULT = 3;

/**
 * The answer when no call chose: each target's top few hits on the kept
 * sources ({@link UNJUDGED_HITS}, by search rank), each on its own source
 * (through a kept source's join only when its own source was not kept),
 * the sources in box 4's order.
 */
export function unjudged(
   grouped: Grouped,
   targets: readonly Target[],
): RankedSource[] {
   return unjudgedCut(grouped, targets).sources;
}

/**
 * {@link unjudged}, and per field target how many distinct fields search
 * offered and how many of them were served.
 */
function unjudgedCut(
   grouped: Grouped,
   targets: readonly Target[],
): {
   sources: RankedSource[];
   cut: Array<{ target: Target; kept: number; offered: number }>;
} {
   // A field a kept source holds itself is served there, not also through
   // every join that reaches it.
   const own = new Set(
      grouped.sources.flatMap((g) =>
         [...g.offers.values()]
            .flat()
            .filter((o) => !o.via)
            .map((o) => o.hit.key),
      ),
   );
   const top = new Map<number, Set<string>>();
   const cut: Array<{ target: Target; kept: number; offered: number }> = [];
   const fieldTargets = targets.filter((t) => t.type !== "source");
   for (const t of fieldTargets) {
      const ranked = grouped.sources
         .flatMap((g) => g.offers.get(t.index) ?? [])
         .filter((o) => !o.via || !own.has(o.via))
         .sort((a, b) => a.rank - b.rank);
      const all = ranked.slice(
         0,
         UNJUDGED_HITS[t.type] ?? UNJUDGED_HITS_DEFAULT,
      );
      const kept = new Set(all.map((o) => o.hit.key));
      top.set(t.index, kept);
      const offered = new Set(ranked.map((o) => o.hit.key)).size;
      if (offered > kept.size)
         cut.push({ target: t, kept: kept.size, offered });
   }
   const sources = grouped.sources.map((g) => ({
      source: g.source,
      picks: [...g.offers]
         .filter(([target]) => top.has(target))
         .map(([target, offers]) => ({
            target,
            keys: offers
               .map((o) => o.hit.key)
               .filter((k) => top.get(target)?.has(k)),
         })),
   }));
   return { sources, cut };
}

/**
 * Caller-visible: with no ranking model, a target whose search matches were
 * cut to its top few. Names the target and how many were considered: the
 * response can carry fewer, since box 6's field limits apply after this cut
 * and warn on their own.
 */
export function unjudgedCutWarnings(
   cut: ReadonlyArray<{ target: Target; kept: number; offered: number }>,
): string[] {
   return cut.map(({ target, kept, offered }) => {
      // A value target's fields are dimensions; the caller lists dimensions.
      const kind =
         target.type === "dimensional_value" ? "dimension" : target.type;
      return `No ranking model checked these results, so only the top ${kept} of ${offered} search matches for the ${kind} target ${JSON.stringify(target.text)} were considered, by search rank. A search scoped to one source is cut the same way. If a field you need is missing, list the source's fields instead: call get_context with \`scopes\` set to the source and a \`${kind}\` target with no \`search_text\`, which returns every ${kind} of that source.`;
   });
}

/**
 * The implicit target box 4 offers a source's date fields for when the
 * question names a period. It is asked last, after the Call's own targets.
 */
export const PERIOD_TARGET_TEXT =
   "the date or time field to group or filter by for the period the question names";

/**
 * What one source's call is asked: the field targets it holds a hit for, in
 * the Call's order, then the period target when box 4 offered date fields;
 * and the source's offers with the period's date fields among them. A
 * `source` target is never asked: its hits are sources, and the ordering
 * call is its ranking (box 6 serves them). A source with no field target to
 * ask, or whose offers are all fields of other sources reached through its
 * joins, gets no call.
 */
export function askedOf(
   group: SourceGroup,
   targets: readonly Target[],
): { asked: Target[]; view: SourceGroup } {
   const fieldTargets = targets.filter(
      (t) => t.type !== "source" && group.offers.has(t.index),
   );
   // A source whose offers all reach other sources through its joins gets no
   // call: those fields are on their own sources' cards, which are kept.
   const ownOffer = fieldTargets.some((t) =>
      group.offers.get(t.index)!.some((o) => !o.via),
   );
   const asked = ownOffer ? fieldTargets : [];
   if (asked.length === 0 || !group.periodDates?.length)
      return { asked, view: group };
   const offers = new Map(group.offers);
   offers.set(
      PERIOD_TARGET,
      group.periodDates.map((key) => ({
         hit: { key, score: 0, ranks: {} },
         rank: 0,
      })),
   );
   return {
      asked: [
         ...asked,
         {
            index: PERIOD_TARGET,
            type: "dimension",
            text: PERIOD_TARGET_TEXT,
            kinds: KINDS_BY_TARGET.dimension,
         },
      ],
      view: { ...group, offers },
   };
}

/** Most of a source's targets one pick call is asked about. */
export const TARGETS_PER_PICK_CALL = 8;

/** One pick call: a kept source and the batch of its targets it asks about. */
export interface PickJob {
   group: SourceGroup;
   /** The batch's place among the source's calls, from 0. */
   batch: number;
   asked: Target[];
   /** The source's offers, with the period's date fields among them. */
   view: SourceGroup;
}

/**
 * A source's pick calls: its field targets ({@link askedOf}) in batches of
 * {@link TARGETS_PER_PICK_CALL}, in the Call's order, each its own call. The
 * period target, which is implicit, rides in the last batch. None for a
 * source with no field target to ask.
 */
export function pickJobs(
   group: SourceGroup,
   targets: readonly Target[],
): PickJob[] {
   const { asked, view } = askedOf(group, targets);
   const own = asked.filter((t) => t.index !== PERIOD_TARGET);
   const jobs: PickJob[] = [];
   for (let i = 0; i < own.length; i += TARGETS_PER_PICK_CALL) {
      jobs.push({
         group,
         batch: jobs.length,
         asked: own.slice(i, i + TARGETS_PER_PICK_CALL),
         view,
      });
   }
   const period = asked.filter((t) => t.index === PERIOD_TARGET);
   if (jobs.length > 0) jobs[jobs.length - 1].asked.push(...period);
   return jobs;
}

function errorText(error: unknown): string {
   return (error instanceof Error ? error.message : String(error)).slice(
      0,
      300,
   );
}

/** Box 5. Never throws for a model failure. */
export async function rerank(args: {
   index: PerSourceIndex;
   grouped: Grouped;
   targets: readonly Target[];
   /** The caller's `user_prompt`, read by both calls. */
   question?: string;
   /** The model; null means no call is made (no LLM, or the judge off). */
   chat: ChatModel | null;
   /**
    * The LLM is configured and the judge is on, but its client could not be
    * built. The answer is then the degraded one, warned and marked
    * unchecked, not the quiet answer of a server with no LLM.
    */
   unavailable?: boolean;
   /** The package's own pick instructions (`retrieval.prompts.judge`). */
   instructions?: string;
   /** Most pick calls in flight at once. */
   concurrency: number;
   bounds: RerankBounds;
   /** The request's own signal: its deadline or the client's cancel. */
   signal?: AbortSignal;
   /**
    * The chat requests this request may still send
    * (`retrieval.llm.maxCallsPerRequest`), or null for no ceiling.
    */
   remaining?: () => number | null;
}): Promise<Reranked> {
   const { index, grouped, targets, chat, bounds } = args;
   const groups = grouped.sources;
   if (!chat || groups.length === 0) {
      // A client that could not be built answers degraded whenever a call
      // was due: a pick call, or the ordering call (two or more sources).
      if (
         args.unavailable &&
         (groups.length > 1 ||
            groups.some((g) => pickJobs(g, targets).length > 0))
      ) {
         return degradedAnswer(grouped, targets, []);
      }
      const { sources, cut } = unjudgedCut(grouped, targets);
      return {
         sources,
         mode: "unjudged",
         order: groups.length > 1 ? "box4" : "one_source",
         ranking: "relevance",
         calls: [],
         warnings: unjudgedCutWarnings(cut),
      };
   }
   const stage = new AbortController();
   const timer = setTimeout(
      () => stage.abort(new Error("the ranking step ran out of time")),
      bounds.deadlineMs,
   );
   const stageSignal = args.signal
      ? AbortSignal.any([args.signal, stage.signal])
      : stage.signal;

   /**
    * The calls, in box 4's order, that the request's slots let try once
    * more: an attempt may take two requests (the JSON repair re-ask). So
    * which calls are sent never depends on which call finished first.
    */
   const allowed = <T>(items: readonly T[], reserve = 0): T[] => {
      const left = args.remaining?.() ?? null;
      if (left === null) return [...items];
      return items.slice(0, Math.max(0, Math.floor((left - reserve) / 2)));
   };
   // The pick calls: one per batch of a source's field targets. A source
   // with no field target to ask gets none.
   const jobs = groups.flatMap((g) => pickJobs(g, targets));
   // The first round's calls, counted before the ordering call starts
   // (a metered call is counted as it is sent), with one slot kept for it.
   const firstRound = allowed(jobs, groups.length > 1 ? 1 : 0);
   const left = args.remaining?.() ?? null;
   const orderSent =
      groups.length > 1 &&
      (jobs.length > 0 ? firstRound.length > 0 : left === null || left > 0);

   // Every chat request of this box, pick or ordering, goes through one
   // gate, so `retrieval.llm.concurrency` bounds them all.
   const gate = concurrencyGate(args.concurrency);
   // The ordering call: queued just before the first round's picks, with
   // one pick attempt's time once it is sent, so at `concurrency: 1` the
   // picks behind it still get the rest of the stage. One request: no retry
   // and no JSON repair re-ask, since a reply it cannot use only leaves box
   // 4's order.
   const startOrdering = (): Promise<number[] | undefined> =>
      orderSent
         ? gate(() =>
              // A call still queued when the stage deadline passed is not sent.
              stageSignal.aborted
                 ? Promise.reject(stageSignal.reason)
                 : chat.complete({
                      system: orderSystemPrompt(),
                      prompt: renderOrderPrompt(
                         index,
                         groups,
                         targets,
                         args.question,
                      ),
                      maxTokens: orderMaxTokens(groups.length),
                      retry: ONE_TRY,
                      signal: AbortSignal.any([
                         stageSignal,
                         AbortSignal.timeout(bounds.attemptMs),
                      ]),
                   }),
           )
              .then((r) => parseAndValidate(r.text, validateOrder))
              .catch(() => undefined)
         : Promise.resolve(undefined);

   /** One pick call's request. */
   const requestOf = (job: PickJob) => {
      const options = judgeOptions(job.view, job.asked);
      const labels = valueLabels(job.view, job.asked, options);
      return {
         system: pickSystemPrompt(job.asked, args.instructions),
         prompt: renderPickPrompt(
            index,
            job.view,
            job.asked,
            options,
            args.question,
         ),
         maxTokens: judgeMaxTokens(
            job.asked.length,
            options.length,
            labels.size,
         ),
         validate: validateVerdict(
            job.asked,
            options,
            labels,
            optionNumbersByName(index, options),
         ),
         retry: ONE_TRY,
      };
   };
   type Attempt = { picks?: JudgePick[]; unlisted?: number[]; error?: unknown };
   /** One attempt of one pick call. */
   const attempt = async (job: PickJob): Promise<Attempt> => {
      if (stageSignal.aborted) return { error: stageSignal.reason };
      try {
         const reply = await chat.completeJson({
            ...requestOf(job),
            signal: AbortSignal.any([
               stageSignal,
               AbortSignal.timeout(bounds.attemptMs),
            ]),
         });
         return {
            picks: reply.value.picks,
            ...(reply.value.unlisted ? { unlisted: reply.value.unlisted } : {}),
         };
      } catch (error) {
         return { error };
      }
   };

   const attempts = new Map<PickJob, number>(jobs.map((j) => [j, 0]));
   const outcomes = new Map<PickJob, Attempt>();
   let reply: number[] | undefined;
   let ordering: Promise<number[] | undefined> | undefined;
   try {
      // The first attempts, all together; then a second for each that
      // failed, all together, while the stage deadline allows.
      let pending = firstRound;
      for (const j of jobs) {
         if (!pending.includes(j))
            outcomes.set(j, { error: new Error(NOT_SENT) });
      }
      for (
         let round = 0;
         round < PICK_ATTEMPTS && pending.length > 0;
         round++
      ) {
         if (stageSignal.aborted) break;
         const tried = pending;
         // The ordering call is queued first, so it takes the first free
         // slot rather than waiting behind the first round's picks; then
         // every attempt is queued at once, and the gate decides how many run.
         ordering ??= startOrdering();
         const results = await Promise.all(
            tried.map((j) => gate(() => attempt(j))),
         );
         tried.forEach((j, i) => {
            attempts.set(j, (attempts.get(j) ?? 0) + 1);
            outcomes.set(j, results[i]);
         });
         pending = allowed(tried.filter((j) => !outcomes.get(j)?.picks));
      }
      // A late ordering reply is waited for until its own attempt bound or
      // the stage deadline, whichever comes first: then the order is box 4's.
      reply = await (ordering ?? startOrdering());
   } finally {
      clearTimeout(timer);
   }
   const batched = new Set(
      jobs.filter((j) => j.batch > 0).map((j) => j.group.source),
   );
   const calls: PickCall[] = jobs.map((j) => {
      const o: Attempt = outcomes.get(j) ?? { error: stageSignal.reason };
      return {
         source: j.group.source,
         ...(batched.has(j.group.source) ? { batch: j.batch + 1 } : {}),
         outcome: o.picks ? ("answered" as const) : ("failed" as const),
         attempts: attempts.get(j) ?? 0,
         ...(o.picks
            ? {}
            : { error: errorText(o.error ?? stageSignal.reason) }),
      };
   });
   if (jobs.length > 0 && jobs.every((j) => !outcomes.get(j)?.picks)) {
      return degradedAnswer(grouped, targets, calls);
   }
   // Every kept source is served. A call that failed, or was never sent,
   // does not drop its source: the targets it was asked about are served
   // that source's own top hits, unjudged and marked.
   const ranked = new Map<string, RankedSource>();
   for (const g of groups) {
      const picks: JudgePick[] = [];
      const unchecked: number[] = [];
      for (const j of jobs.filter((x) => x.group === g)) {
         const answered = outcomes.get(j)?.picks;
         if (answered) {
            picks.push(...answered);
            continue;
         }
         for (const t of j.asked) {
            if (t.index === PERIOD_TARGET) continue;
            const keys = topOwnHits(g, t.index);
            if (keys.length === 0) continue;
            picks.push({ target: t.index, keys });
            unchecked.push(t.index);
         }
      }
      ranked.set(g.source, {
         source: g.source,
         picks,
         ...(unchecked.length > 0 ? { unchecked } : {}),
      });
   }
   const { order, outcome } = orderSources(
      groups.map((g) => g.source),
      reply,
   );
   // Two or more sources and no usable ordering reply (failed, late, or
   // never sent for the call limit): the order is search's.
   const unordered = outcome === "box4";
   return {
      sources: order.map((s) => ranked.get(s)!),
      mode: "judged",
      order: outcome,
      ranking: unordered ? "search" : "relevance",
      calls,
      warnings: [
         ...leftOutWarnings(index, calls),
         ...unlistedValueWarnings(
            targets,
            jobs.flatMap((j) => outcomes.get(j)?.unlisted ?? []),
         ),
         // A source target's results are the sources in the ordering
         // call's order: without one, they are search's, unranked.
         ...(unordered && targets.some((t) => t.type === "source")
            ? [DEGRADED_WARNING]
            : []),
      ],
   };
}

/**
 * Caller-visible: a value target whose pick reply named a stored value that
 * was not among those listed. The value is dropped, with no second call.
 */
export function unlistedValueWarnings(
   targets: readonly Target[],
   unlisted: readonly number[],
): string[] {
   return [...new Set(unlisted)]
      .sort((a, b) => a - b)
      .flatMap((i) => {
         const t = targets.find((x) => x.index === i);
         return t
            ? [
                 `The final ranking step named a stored value for ${JSON.stringify(t.text)} that was not among the values search found, so it was left out. Check the picked field's values with execute_query.`,
              ]
            : [];
      });
}

/** How many of a target's top hits a source serves when its call failed. */
export const UNCHECKED_HITS_PER_TARGET = 2;

/** A source's own top hits for a target (not through a join), by search rank. */
function topOwnHits(group: SourceGroup, target: number): string[] {
   return (group.offers.get(target) ?? [])
      .filter((o) => !o.via)
      .sort((a, b) => a.rank - b.rank)
      .slice(0, UNCHECKED_HITS_PER_TARGET)
      .map((o) => o.hit.key);
}

/** The `error` of a pick call that was never sent for the call limit. */
const NOT_SENT =
   "not sent: retrieval.llm.maxCallsPerRequest leaves no room for it";

/**
 * Caller-visible: the sources a pick call failed for, or was never sent
 * for, by name and reason, and what that means for the answer. Names no
 * setting.
 */
export function leftOutWarnings(
   index: PerSourceIndex,
   calls: readonly PickCall[],
): string[] {
   const name = (s: string) => index.catalog.sources.get(s)?.name ?? s;
   const failed = calls.filter((c) => c.outcome === "failed");
   const sources = (cs: readonly PickCall[]) => [
      ...new Set(cs.map((c) => name(c.source))),
   ];
   const out: string[] = [];
   const broken = sources(failed.filter((c) => c.error !== NOT_SENT));
   const unsent = sources(failed.filter((c) => c.error === NOT_SENT)).filter(
      (s) => !broken.includes(s),
   );
   const served = `so for the targets it was asked about there, each is served its top ${UNCHECKED_HITS_PER_TARGET} search matches on that source, not checked (their matched_targets say so). Calling get_context again, or with scopes[].source set to that source, may rank them.`;
   if (broken.length > 0) {
      out.push(
         `The final ranking step failed for ${broken.length === 1 ? "source" : "sources"} ${broken.join(", ")}, ${served}`,
      );
   }
   if (unsent.length > 0) {
      out.push(
         `${unsent.length === 1 ? "Source" : "Sources"} ${unsent.join(", ")} ${unsent.length === 1 ? "was" : "were"} not ranked because this request reached its limit on model calls, ${served}`,
      );
   }
   return out;
}
