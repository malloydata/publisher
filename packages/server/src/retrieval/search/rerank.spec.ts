// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildPerSourceIndexFixture,
   type PerSourceIndexFixture,
} from "../../test_helpers/per_source_index_fixture";
import { embedText } from "../../test_helpers/get_context_llm_harness";
import { toUnit } from "../index/vectors";
import type { ChatModel, JsonChatRequest } from "../llm/types";
import { ChatModelImpl } from "../llm/chat_model";
import { LlmMeter } from "../llm/llm_calls";
import { KINDS_BY_TARGET, search, type Target } from "./find";
import { groupBySource, type Grouped } from "./group";
import {
   DEGRADED_WARNING,
   MAX_RERANK_DEADLINE_MS,
   PICK_ATTEMPTS,
   PICK_ATTEMPT_MS,
   pickJobs,
   rerank,
   rerankBounds,
   TARGETS_PER_PICK_CALL,
   UNCHECKED_HITS_PER_TARGET,
   unjudged,
   UNJUDGED_HITS,
   unjudgedCutWarnings,
} from "./rerank";

let f: PerSourceIndexFixture;
beforeAll(async () => {
   f = await buildPerSourceIndexFixture();
});
afterAll(async () => f.close());

const t = (index: number, type: Target["type"], text: string): Target => ({
   index,
   type,
   text,
   kinds: KINDS_BY_TARGET[type],
});

const TARGETS = [
   t(0, "measure", "number of flights"),
   t(1, "dimension", "city name"),
];

function grouped(
   targets = TARGETS,
   allow: (n: { source: string }) => boolean = () => true,
): Grouped {
   return groupBySource({
      index: f.index,
      allow: (n) => allow(n),
      hits: search({
         index: f.index,
         queries: targets.map((x) => ({
            target: x,
            vector: toUnit(embedText(x.text)),
         })),
         values: true,
         valueMeaning: false,
         allow,
      }),
   });
}

const COUNT = "measure:flights@travel.malloy:flight_count";
const STATE = "dimension:cities@travel.malloy:state";
const CITIES = "cities@travel.malloy";
const TWO = [t(0, "measure", "flights"), t(1, "dimension", "state")];

/**
 * Two kept sources, each the only holder of one target: flights (its count)
 * and cities (its state; no source joins cities).
 */
function twoSources(): Grouped {
   const hit = (target: Target, key: string) => ({
      target,
      candidates: [{ key, score: 1, ranks: {} }],
      lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
      valuePhrases: [],
      meaningPhrases: [],
   });
   const g = groupBySource({
      index: f.index,
      hits: [hit(TWO[0], COUNT), hit(TWO[1], STATE)],
      allow: () => true,
   });
   expect(g.sources.map((s) => s.source)).toEqual([
      "flights@travel.malloy",
      CITIES,
   ]);
   return g;
}

/** Box 5 under a metered real client with `limit` requests, recording what was sent. */
async function metered(limit: number, fail: (source: string) => void) {
   const sent: string[] = [];
   const raw = {
      send: async (req: { prompt: string }) => {
         const isOrder = req.prompt.includes("<sources>");
         const source = sourceOf(req.prompt) ?? "";
         if (!isOrder) fail(source);
         sent.push(isOrder ? "order" : `pick ${source}`);
         return {
            text: isOrder
               ? '{"sources":[1,2]}'
               : JSON.stringify(
                    pickFirst({
                       prompt: req.prompt,
                    } as JsonChatRequest<unknown>),
                 ),
            usage: {},
         };
      },
   };
   const chat = new ChatModelImpl("openai", "m", raw as never, {
      timeoutMs: 10_000,
   });
   const meter = new LlmMeter(limit);
   const out = await rerank({
      index: f.index,
      grouped: twoSources(),
      targets: TWO,
      chat: meter.wrap(chat),
      concurrency: 4,
      bounds: rerankBounds(30_000),
      remaining: () => meter.remaining(),
   });
   return { sent, out };
}

/** The source a pick prompt shows. */
const sourceOf = (prompt: string) => /^Source: (\S+)/m.exec(prompt)?.[1];

type Reply = (req: JsonChatRequest<unknown>) => unknown | Promise<unknown>;

/** A chat model that answers by rule, records every call, and honours the call's signal. */
function fakeChat(pick: Reply, order: Reply) {
   const calls: Array<{ kind: "pick" | "order"; prompt: string }> = [];
   const chat: ChatModel = {
      provider: "openai-compatible",
      model: "fake",
      // The ordering call: one plain request, its reply read as JSON.
      complete: async (req) => {
         calls.push({ kind: "order", prompt: req.prompt });
         const value = await Promise.race([
            Promise.resolve(
               order({
                  ...req,
                  validate: (v) => v,
               } as JsonChatRequest<unknown>),
            ),
            new Promise<never>((_, reject) => {
               const cut = () => reject(req.signal?.reason);
               if (req.signal?.aborted) cut();
               else req.signal?.addEventListener("abort", cut, { once: true });
            }),
         ]);
         return {
            text: typeof value === "string" ? value : JSON.stringify(value),
            usage: {},
         };
      },
      completeJson: async <T>(req: JsonChatRequest<T>) => {
         const kind = req.prompt.includes("<sources>") ? "order" : "pick";
         calls.push({ kind, prompt: req.prompt });
         const answer = (kind === "pick" ? pick : order)(
            req as JsonChatRequest<unknown>,
         );
         const value = await Promise.race([
            Promise.resolve(answer),
            new Promise<never>((_, reject) => {
               const cut = () => reject(req.signal?.reason);
               if (req.signal?.aborted) cut();
               else req.signal?.addEventListener("abort", cut, { once: true });
            }),
         ]);
         return { value: req.validate(value), usage: {} };
      },
   };
   return { chat, calls };
}

/** Picks the first field listed under every target. */
const pickFirst: Reply = (req) => {
   const targets = [...req.prompt.matchAll(/^Target (\d+) /gm)].map((m) =>
      Number(m[1]),
   );
   const first = /^ {2}\[(\d+)\] /m.exec(req.prompt)?.[1];
   return {
      picks: targets.map((n) => ({
         target: n,
         candidates: first ? [Number(first)] : [],
      })),
   };
};
const reversed: Reply = (req) => ({
   sources: [...req.prompt.matchAll(/^\[(\d+)\] /gm)]
      .map((m) => Number(m[1]))
      .reverse(),
});
const never: Reply = () => new Promise(() => undefined);

const FAST = { attemptMs: 100, deadlineMs: 400 };

describe("rerankBounds", () => {
   it("gives a pick attempt a fifth of timeoutMs, at least 6 s and at most timeoutMs itself, and the stage two attempts", () => {
      expect(PICK_ATTEMPTS).toBe(2);
      expect(PICK_ATTEMPT_MS).toBe(6_000);
      expect(rerankBounds(30_000)).toEqual({
         attemptMs: 6_000,
         deadlineMs: 12_000,
      });
      expect(rerankBounds(120_000)).toMatchObject({
         attemptMs: 24_000,
         deadlineMs: 48_000,
      });
      expect(rerankBounds(3_000)).toMatchObject({
         attemptMs: 3_000,
         deadlineMs: 6_000,
      });
      expect(rerankBounds(1_000_000).deadlineMs).toBe(MAX_RERANK_DEADLINE_MS);
   });
});

describe("rerank (box 5)", () => {
   it("makes one pick call per kept source and one ordering call, both shown the question, and serves the ordering call's order", async () => {
      const g = grouped();
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         question: "Which city has the most flights?",
         chat,
         concurrency: 2,
         bounds: FAST,
      });
      expect(calls.filter((c) => c.kind === "pick")).toHaveLength(
         g.sources.length,
      );
      expect(calls.filter((c) => c.kind === "order")).toHaveLength(1);
      expect(
         calls.every((c) =>
            c.prompt.includes('"Which city has the most flights?"'),
         ),
      ).toBe(true);
      expect(out.mode).toBe("judged");
      expect(out.order).toBe("ordered");
      expect(out.ranking).toBe("relevance");
      expect(out.sources.map((s) => s.source)).toEqual(
         g.sources.map((s) => s.source).reverse(),
      );
      // Each source keeps its own call's picks, and nothing else.
      for (const s of out.sources) {
         expect(Object.keys(s)).toEqual(["source", "picks"]);
      }
   });

   it("counts the ordering call against the concurrency limit: at 1, one request is in flight at a time", async () => {
      const g = grouped();
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      let inFlight = 0;
      let most = 0;
      const counted =
         <A extends unknown[], R>(fn: (...a: A) => Promise<R>) =>
         async (...a: A): Promise<R> => {
            most = Math.max(most, ++inFlight);
            try {
               await new Promise((r) => setTimeout(r, 5));
               return await fn(...a);
            } finally {
               inFlight--;
            }
         };
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat: {
            ...chat,
            complete: counted(chat.complete),
            completeJson: counted(
               chat.completeJson,
            ) as ChatModel["completeJson"],
         },
         concurrency: 1,
         bounds: FAST,
      });
      expect(calls.filter((c) => c.kind === "order")).toHaveLength(1);
      expect(out.order).toBe("ordered");
      expect(most).toBe(1);
   });

   it("keeps a source whose call fails twice, served from its own top two hits per target, unjudged and marked, in the ordering call's order", async () => {
      const g = grouped();
      const failing = g.sources[0].source;
      const name = f.index.catalog.sources.get(failing)!.name;
      const { chat, calls } = fakeChat((req) => {
         if (sourceOf(req.prompt) === name) throw new Error("bad gateway");
         return pickFirst(req);
      }, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(out.mode).toBe("judged");
      // Every kept source is served, in the ordering call's order.
      expect(out.sources.map((s) => s.source)).toEqual(
         g.sources.map((s) => s.source).reverse(),
      );
      expect(out.calls.find((c) => c.source === failing)).toMatchObject({
         outcome: "failed",
         attempts: 2,
         error: "bad gateway",
      });
      expect(
         calls.filter((c) => c.kind === "pick" && sourceOf(c.prompt) === name),
      ).toHaveLength(2);
      const kept = out.sources.find((s) => s.source === failing)!;
      const group = g.sources[0];
      const asked = TARGETS.filter((x) => group.offers.has(x.index));
      expect(kept.unchecked).toEqual(asked.map((x) => x.index));
      for (const x of asked) {
         expect(kept.picks.find((p) => p.target === x.index)?.keys).toEqual(
            (group.offers.get(x.index) ?? [])
               .filter((o) => !o.via)
               .slice(0, UNCHECKED_HITS_PER_TARGET)
               .map((o) => o.hit.key),
         );
      }
      for (const s of out.sources.filter((x) => x.source !== failing))
         expect(s.unchecked).toBeUndefined();
      expect(out.warnings).toEqual([
         `The final ranking step failed for source ${name}, so for the targets it was asked about there, each is served its top 2 search matches on that source, not checked (their matched_targets say so). Calling get_context again, or with scopes[].source set to that source, may rank them.`,
      ]);
   });

   it("serves a failed source's top hits, unjudged, for a target only it held, and says so", async () => {
      const g = twoSources();
      const { chat } = fakeChat((req) => {
         if (sourceOf(req.prompt) === "cities") throw new Error("vendor 500");
         return pickFirst(req);
      }, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TWO,
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(out.mode).toBe("judged");
      expect(out.calls.find((c) => c.source === CITIES)).toMatchObject({
         outcome: "failed",
      });
      const cities = out.sources.find((s) => s.source === CITIES);
      expect(cities).toEqual({
         source: CITIES,
         picks: [{ target: 1, keys: [STATE] }],
         unchecked: [1],
      });
      expect(out.warnings).toEqual([
         "The final ranking step failed for source cities, so for the targets it was asked about there, each is served its top 2 search matches on that source, not checked (their matched_targets say so). Calling get_context again, or with scopes[].source set to that source, may rank them.",
      ]);
   });

   it("counts the ordering call once against maxCallsPerRequest: a limit of 5 sends both pick calls", async () => {
      const { sent, out } = await metered(5, () => undefined);
      expect(sent.sort()).toEqual(["order", "pick cities", "pick flights"]);
      expect(out.calls.map((c) => c.outcome)).toEqual(["answered", "answered"]);
      expect(out.warnings).toEqual([]);
   });

   it("names a source the call limit left unsent, and serves its only target unjudged", async () => {
      // 3 = the ordering call + one pick call (two slots: its JSON re-ask).
      const { sent, out } = await metered(3, () => undefined);
      expect(sent.sort()).toEqual(["order", "pick flights"]);
      expect(out.calls.find((c) => c.source === CITIES)).toMatchObject({
         outcome: "failed",
         attempts: 0,
      });
      expect(out.sources.find((s) => s.source === CITIES)).toEqual({
         source: CITIES,
         picks: [{ target: 1, keys: [STATE] }],
         unchecked: [1],
      });
      expect(out.warnings).toEqual([
         "Source cities was not ranked because this request reached its limit on model calls, so for the targets it was asked about there, each is served its top 2 search matches on that source, not checked (their matched_targets say so). Calling get_context again, or with scopes[].source set to that source, may rank them.",
      ]);
   });

   it("retries a late attempt once, inside the attempt bound", async () => {
      const g = grouped([t(0, "measure", "number of flights")], () => true);
      let n = 0;
      const { chat } = fakeChat(
         (req) => (++n === 1 ? never(req) : pickFirst(req)),
         reversed,
      );
      const solo = { sources: g.sources.slice(0, 1), unresolved: [] };
      const started = Date.now();
      const out = await rerank({
         index: f.index,
         grouped: solo,
         targets: [t(0, "measure", "number of flights")],
         chat,
         concurrency: 1,
         bounds: FAST,
      });
      expect(out.calls[0]).toMatchObject({ outcome: "answered", attempts: 2 });
      expect(Date.now() - started).toBeLessThan(FAST.deadlineMs);
   });

   it("serves search's top hits with the warning, never an error, when every pick call fails", async () => {
      const g = grouped();
      const { chat } = fakeChat(() => {
         throw new Error("model down");
      }, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(out.mode).toBe("degraded");
      expect(out.order).toBe("box4");
      expect(out.ranking).toBe("search");
      expect(out.warnings).toEqual([DEGRADED_WARNING]);
      expect(DEGRADED_WARNING).toStartWith(
         "The final ranking step was unavailable, so these results are the top few search matches without it.",
      );
      expect(out.sources).toEqual(
         unjudged(g, TARGETS).map((r) => ({
            ...r,
            unchecked: r.picks.map((p) => p.target),
         })),
      );
      // A measure target serves its top three hits, a dimension its top five.
      const count = (target: number) =>
         out.sources.reduce(
            (n, s) =>
               n + (s.picks.find((p) => p.target === target)?.keys.length ?? 0),
            0,
         );
      expect(count(0)).toBe(3);
      expect(count(1)).toBeLessThanOrEqual(5);
   });

   it("ends at the stage deadline when every call hangs, and still answers", async () => {
      const g = grouped();
      const { chat } = fakeChat(never, never);
      const started = Date.now();
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 1,
         bounds: { attemptMs: 1_000, deadlineMs: 150 },
      });
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(out.mode).toBe("degraded");
   });

   it("waits for a late ordering call until the stage deadline, then keeps box 4's order", async () => {
      const g = grouped();
      const { chat } = fakeChat(pickFirst, never);
      const started = Date.now();
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 4,
         bounds: { attemptMs: 2_000, deadlineMs: 300 },
      });
      // Not cut when the picks end: the stage deadline ends it.
      expect(Date.now() - started).toBeGreaterThanOrEqual(290);
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(out.calls.every((c) => c.outcome === "answered")).toBe(true);
      expect(out.order).toBe("box4");
      const served = out.sources.map((s) => s.source);
      expect(served).toEqual(
         g.sources.map((s) => s.source).filter((s) => served.includes(s)),
      );
   });

   it("bounds a slow ordering call by one attempt, so at concurrency 1 the picks behind it are still sent", async () => {
      const g = grouped();
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat, calls } = fakeChat(pickFirst, never);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 1,
         bounds: { attemptMs: 100, deadlineMs: 400 },
      });
      expect(calls[0].kind).toBe("order");
      expect(out.calls.length).toBe(g.sources.length);
      expect(out.calls.every((c) => c.outcome === "answered")).toBe(true);
      expect(out.mode).toBe("judged");
      // The picks were checked; only the order is search's.
      expect(out.order).toBe("box4");
      expect(out.ranking).toBe("search");
      expect(out.warnings).toEqual([]);
   });

   it("keeps box 4's order when the ordering reply is unusable", async () => {
      const g = grouped();
      for (const bad of [{ sources: [] }, { sources: [99] }, "nonsense"]) {
         const { chat } = fakeChat(pickFirst, () => bad);
         const out = await rerank({
            index: f.index,
            grouped: g,
            targets: TARGETS,
            chat,
            concurrency: 4,
            bounds: FAST,
         });
         expect(out.order).toBe("box4");
         expect(out.ranking).toBe("search");
      }
   });

   it("makes no ordering call for one kept source", async () => {
      const g = grouped(
         TARGETS,
         (n: { source: string }) => n.source === "flights",
      );
      expect(g.sources).toHaveLength(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat,
         concurrency: 1,
         bounds: FAST,
      });
      expect(calls.map((c) => c.kind)).toEqual(["pick"]);
      expect(out.order).toBe("one_source");
   });

   it("calls nothing without a model: box 4's sources, each target's top hits", async () => {
      const g = grouped();
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: TARGETS,
         chat: null,
         concurrency: 1,
         bounds: FAST,
      });
      expect(out).toMatchObject({
         mode: "unjudged",
         ranking: "relevance",
         calls: [],
      });
      // Each target whose search matches were cut says so, with the counts.
      const cut = out.warnings.map((w) =>
         /^No ranking model checked these results, so only the top (\d+) of (\d+) search matches for the (\w+) target "(.*)" were considered, by search rank\. A search scoped to one source is cut the same way\. If a field you need is missing, list the source's fields instead: call get_context with `scopes` set to the source and a `(\w+)` target with no `search_text`, which returns every (\w+) of that source\.$/
            .exec(w)
            ?.slice(1),
      );
      expect(cut.length).toBeGreaterThan(0);
      for (const m of cut) {
         expect(m).toBeDefined();
         const [kept, offered, type, , listed, every] = m!;
         expect(Number(kept)).toBe(UNJUDGED_HITS[type]);
         expect(Number(offered)).toBeGreaterThan(Number(kept));
         // The advice lists the target's own kind.
         expect([listed, every]).toEqual([type, type]);
      }
      expect(out.sources).toEqual(unjudged(g, TARGETS));
      expect(out.sources.map((s) => s.source)).toEqual(
         g.sources.map((s) => s.source),
      );
   });

   it("names a value target's kind as dimension, the kind a listing takes", () => {
      const [w] = unjudgedCutWarnings([
         { target: t(0, "dimensional_value", "Denver"), kept: 3, offered: 9 },
      ]);
      expect(w).toContain('for the dimension target "Denver"');
      expect(w).toContain("a `dimension` target with no `search_text`");
      expect(w).not.toContain("dimensional_value");
   });

   it("answers the degraded way, warned and marked, when the LLM is configured but its client could not be built", async () => {
      const out = await rerank({
         index: f.index,
         grouped: grouped(),
         targets: TARGETS,
         chat: null,
         unavailable: true,
         concurrency: 1,
         bounds: FAST,
      });
      expect(out).toMatchObject({
         mode: "degraded",
         ranking: "search",
         calls: [],
         warnings: [DEGRADED_WARNING],
      });
      for (const s of out.sources) {
         expect(s.unchecked).toEqual(s.picks.map((p) => p.target));
      }
   });

   it("answers the degraded way when the client could not be built and only the ordering call was due", async () => {
      const only = [t(0, "source", "flights between airports")];
      const g = grouped(only);
      expect(g.sources.length).toBeGreaterThan(1);
      expect(g.sources.every((s) => pickJobs(s, only).length === 0)).toBe(true);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: only,
         chat: null,
         unavailable: true,
         concurrency: 1,
         bounds: FAST,
      });
      expect(out).toMatchObject({
         mode: "degraded",
         ranking: "search",
         warnings: [DEGRADED_WARNING],
      });
   });

   it("keeps the quiet answer when the client could not be built and no call was due", async () => {
      const g = grouped(
         [t(0, "source", "flights between airports")],
         (n) => n.source === "flights",
      );
      expect(g.sources).toHaveLength(1);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [t(0, "source", "flights between airports")],
         chat: null,
         unavailable: true,
         concurrency: 1,
         bounds: FAST,
      });
      expect(out).toMatchObject({
         mode: "unjudged",
         ranking: "relevance",
         warnings: [],
      });
   });
});

describe("rerank: a source target", () => {
   const SOURCE = t(0, "source", "flights between airports");
   const FIELD = t(1, "measure", "number of flights");

   it("is in no pick call: a source with only source-target hits gets none, and the ordering call lists it", async () => {
      const g = grouped([SOURCE, FIELD]);
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [SOURCE, FIELD],
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      const picks = calls.filter((c) => c.kind === "pick");
      expect(picks.length).toBeGreaterThan(0);
      for (const c of picks) {
         expect(c.prompt).not.toContain(JSON.stringify(SOURCE.text));
         expect(c.prompt).toContain(JSON.stringify(FIELD.text));
      }
      // One call per source with a field-target hit of its own, none for the
      // rest: a source whose hits all reach other sources through its joins
      // (legs, through flight) is not asked.
      const asked = g.sources.filter((s) =>
         (s.offers.get(FIELD.index) ?? []).some((o) => !o.via),
      );
      expect(asked.length).toBeLessThan(
         g.sources.filter((s) => s.offers.has(FIELD.index)).length,
      );
      expect(picks.length).toBe(asked.length);
      const order = calls.filter((c) => c.kind === "order");
      expect(order).toHaveLength(1);
      expect(order[0].prompt).toContain(
         `source: ${JSON.stringify(SOURCE.text)}`,
      );
      // Every kept source is served, a source-only one with no picks.
      expect(new Set(out.sources.map((s) => s.source))).toEqual(
         new Set(g.sources.map((s) => s.source)),
      );
      for (const s of out.sources) {
         expect(s.picks.some((p) => p.target === SOURCE.index)).toBe(false);
      }
   });

   it("makes no model call at all for a request of source targets alone with one kept source", async () => {
      const g = grouped([SOURCE], (n) => n.source === "flights");
      expect(g.sources).toHaveLength(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [SOURCE],
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(calls).toEqual([]);
      expect(out.mode).toBe("judged");
      expect(out.order).toBe("one_source");
      expect(out.sources).toEqual([{ source: g.sources[0].source, picks: [] }]);
      expect(out.warnings).toEqual([]);
   });

   it("sends only the ordering call for source targets alone with several kept sources", async () => {
      const g = grouped([SOURCE]);
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [SOURCE],
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(calls.map((c) => c.kind)).toEqual(["order"]);
      expect(out.order).toBe("ordered");
      expect(out.ranking).toBe("relevance");
      expect(out.sources.map((s) => s.source)).toEqual(
         g.sources.map((s) => s.source).reverse(),
      );
   });

   it("answers ranking search, warned, for source targets alone when the ordering call fails", async () => {
      const g = grouped([SOURCE]);
      expect(g.sources.length).toBeGreaterThan(1);
      const { chat } = fakeChat(pickFirst, () => {
         throw new Error("model down");
      });
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [SOURCE],
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(out.mode).toBe("judged");
      expect(out.order).toBe("box4");
      expect(out.ranking).toBe("search");
      expect(out.warnings).toEqual([DEGRADED_WARNING]);
   });
});

describe("rerank: a source with more than eight targets", () => {
   it("is asked in batches of eight, one call each, and the batches' picks are merged", async () => {
      expect(TARGETS_PER_PICK_CALL).toBe(8);
      const texts = [
         "number of flights",
         "starting point",
         "origin code",
         "arrival code",
         "arrives at",
         "flight id",
         "origin airport",
         "arrival airport",
         "departure",
         "flights",
      ];
      const many = texts.map((x, i) =>
         t(i, i === 0 ? "measure" : "dimension", x),
      );
      const g = grouped(many, (n) => n.source === "flights");
      expect(g.sources).toHaveLength(1);
      const asked = many.filter((x) => g.sources[0].offers.has(x.index));
      expect(asked.length).toBeGreaterThan(8);
      const jobs = pickJobs(g.sources[0], many);
      expect(jobs.map((j) => j.asked.length)).toEqual([8, asked.length - 8]);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: many,
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      const picks = calls.filter((c) => c.kind === "pick");
      expect(picks).toHaveLength(2);
      // Each call numbers its own targets from 1.
      expect(
         picks.map((c) => [...c.prompt.matchAll(/^Target \d+ /gm)].length),
      ).toEqual([8, asked.length - 8]);
      expect(out.calls.map((c) => [c.batch, c.outcome])).toEqual([
         [1, "answered"],
         [2, "answered"],
      ]);
      expect(out.sources[0].picks.map((p) => p.target)).toEqual(
         asked.map((x) => x.index),
      );
   });
});

describe("rerank: a source whose offers all come through its joins", () => {
   it("gets no pick call; the source that holds the fields is asked", async () => {
      const LEGS = "legs@travel.malloy";
      const FLIGHT = t(0, "measure", "number of flights");
      const LEG = t(1, "source", "legs of a trip");
      const g = groupBySource({
         index: f.index,
         allow: () => true,
         hits: [
            {
               target: FLIGHT,
               candidates: [{ key: COUNT, score: 1, ranks: {} }],
               lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
               valuePhrases: [],
               meaningPhrases: [],
            },
            {
               target: LEG,
               candidates: [
                  {
                     key: f.index.catalog.sources.get(LEGS)!.node.key,
                     score: 1,
                     ranks: {},
                  },
               ],
               lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
               valuePhrases: [],
               meaningPhrases: [],
            },
         ],
      });
      const legs = g.sources.find((s) => s.source === LEGS)!;
      expect(legs.offers.get(FLIGHT.index)?.every((o) => o.via)).toBe(true);
      expect(pickJobs(legs, [FLIGHT, LEG])).toEqual([]);
      const { chat, calls } = fakeChat(pickFirst, reversed);
      const out = await rerank({
         index: f.index,
         grouped: g,
         targets: [FLIGHT, LEG],
         chat,
         concurrency: 4,
         bounds: FAST,
      });
      expect(
         calls.filter((c) => c.kind === "pick").map((c) => sourceOf(c.prompt)),
      ).toEqual(["flights"]);
      expect(out.sources.find((s) => s.source === LEGS)?.picks).toEqual([]);
   });
});
