// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import { DEFAULT_EMBEDDING_MIN_SIMILARITY } from "../../config";
import {
   EmbeddingProvider,
   _setEmbeddingProviderForTests,
} from "../llm/embedding_provider";
import { createCatalogTables } from "../../storage/duckdb/schema";
import {
   compileFcjFixture,
   FCJ_FILES,
   FCJ_IMPORTS,
} from "../../test_helpers/fcj_fixture";
import { DEFAULT_FCJ_SETTINGS } from "../../service/package/package_retrieval_settings";
import { fcjValueFetcher } from "../../test_helpers/fcj_index_fixture";
import {
   callPayload,
   embedText,
   scriptedChat,
   semanticHarness,
   stubEmbeddingProvider,
   untilSemantic,
   type SemanticHarness,
} from "../../test_helpers/get_context_llm_harness";
import { ServiceUnavailableError } from "../../errors";
import { pollFor, pollUntil } from "../../test_helpers/poll";
import { PROVIDER_FAILURE_COOLDOWN_MS } from "../shared";
import {
   loadedRetrievalConfig,
   setRetrievalConfig,
} from "../../settings/retrieval_config";
import { inScope } from "./authorize";
import { unresolvedWarnings } from "./engine";
import { getPackageEmbeddingStatus } from "../index/package_embedding";
import { sourceContextKey } from "../model/package_entities";
import {
   fcjLastSyncedAtOf,
   fcjStateOf,
   fcjVectorProgressOf,
   kickFcjBuild,
   refreshValuesAfterBind,
   VALUE_RETRY_MAX_DELAY_MS,
   valueRetryDelayMs,
} from "../index/engine_state";
import { deleteEngineRows, ENGINE_TABLES } from "../index/catalog_store";
import type {
   EnvironmentPeek,
   PackageLookup,
} from "../../service/server_root/environment_ports";
import type { Environment } from "../../service/environment/environment";
import type { IndexValueFetcher } from "../index/values_index";
import type { Package } from "../../service/package/package";
import type { ChatModel, EmbeddingModel } from "../llm/types";
import { syncVectors, type VectorRow } from "../index/vectors";
import { generateCached } from "../llm/llm_cache";
import { SyncRequestBudget } from "../llm/llm_calls";

let harness: SemanticHarness;
beforeAll(async () => {
   harness = await semanticHarness();
   await createCatalogTables(harness.db);
   harness.registry.valueFetcherOverride = fcjValueFetcher;
});
afterAll(async () => {
   harness.registry.valueFetcherOverride = undefined;
   await harness.close();
});
beforeEach(() => harness.reset());

const scopes = [{ environment: "env", package: "fixture" }];
const full = {
   requestInfo: { headers: { "x-publisher-retrieval-trace": "full" } },
};

describe("the search engine", () => {
   it("answers a ranked call from the fcj engine once its index is built", async () => {
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      const first = await callPayload(handler, {
         search_targets: [
            { target_type: "measure", search_text: "number of flights" },
         ],
         scopes,
      });
      expect(first.payload.retrieval).toBe("indexing");
      const { payload } = await untilSemantic(
         handler,
         {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
               { target_type: "dimension", search_text: "start date" },
            ],
            scopes,
         },
         full,
      );
      expect(payload.engine).toBe("fcj");
      expect(
         payload.retrieval_trace.stages.map((s: { name: string }) => s.name),
      ).toContain("search");
      const find = payload.retrieval_trace_full.fcj.search;
      expect(find.map((t: { target_index: number }) => t.target_index)).toEqual(
         [0, 1],
      );
      expect(find[0].candidates[0].id).toBe("measure:flights:flight_count");
      const ids = payload.sources.flatMap(
         (s: { entities?: Array<{ entity_id: string }> }) =>
            (s.entities ?? []).map((e) => e.entity_id),
      );
      expect(ids).toContain("measure:flights:flight_count");
   });

   it("reports the built index's vectors as the embedding status counts", async () => {
      const pkg = (await compileFcjFixture()).pkg as Package;
      const before = await getPackageEmbeddingStatus(
         harness.registry,
         {} as PackageLookup,
         "env",
         "fixture",
         pkg,
      );
      expect(before).toMatchObject({ embeddedRows: 0, totalRows: 0 });
      const handler = harness.handlerFor(pkg);
      await untilSemantic(handler, {
         search_targets: [
            { target_type: "measure", search_text: "number of flights" },
         ],
         scopes,
      });
      const state = fcjStateOf(harness.registry, pkg);
      if (state?.status !== "ready") throw new Error("expected a ready index");
      const rows = state.index.report.vectors.rows;
      const status = await getPackageEmbeddingStatus(
         harness.registry,
         {} as PackageLookup,
         "env",
         "fixture",
         pkg,
      );
      expect(rows).toBeGreaterThan(0);
      expect(status).toMatchObject({
         status: "ready",
         totalRows: rows,
         embeddedRows: rows,
         totalEntities: state.index.vectors.size,
         embeddedEntities: state.index.vectors.size,
      });
   });

   it("reports the rows embedded so far while the index builds", async () => {
      const stub = stubEmbeddingProvider();
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let calls = 0;
      const slow = Object.create(stub) as typeof stub;
      Object.defineProperty(slow, "maxBatch", { value: 20 });
      slow.embedBatch = async (...a: Parameters<typeof stub.embedBatch>) => {
         // The second batch waits, so the build holds at 20 rows.
         if (++calls === 2) await gate;
         return stub.embedBatch(...a);
      };
      _setEmbeddingProviderForTests(slow);
      // Vectors an earlier spec stored would be reused, not embedded.
      await deleteEngineRows(harness.db, "env", "fixture");
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      const request = {
         search_targets: [{ target_type: "measure", search_text: "flights" }],
         scopes,
      };
      try {
         await callPayload(handler, request);
         await pollUntil(
            () =>
               fcjVectorProgressOf(harness.registry, pkg).embeddedRows === 20,
         );
         expect(fcjStateOf(harness.registry, pkg)?.status).toBe("building");
         expect(fcjVectorProgressOf(harness.registry, pkg)).toMatchObject({
            embeddedRows: 20,
            embeddedEntities: 20,
         });
         expect(
            fcjVectorProgressOf(harness.registry, pkg).totalRows,
         ).toBeGreaterThan(20);
         expect(
            Date.parse(fcjLastSyncedAtOf(harness.registry, pkg) ?? ""),
         ).not.toBeNaN();
      } finally {
         release();
      }
      const midBuild = fcjLastSyncedAtOf(harness.registry, pkg) ?? "";
      await untilSemantic(handler, request);
      // The ready index keeps the time of the build's last stored batch.
      expect(fcjLastSyncedAtOf(harness.registry, pkg)! >= midBuild).toBe(true);
   });

   it("keeps the original write time when a rebuild reuses every vector", async () => {
      _setEmbeddingProviderForTests(stubEmbeddingProvider());
      await deleteEngineRows(harness.db, "env", "fixture");
      const request = {
         search_targets: [{ target_type: "measure", search_text: "flights" }],
         scopes,
      };
      const first = (await compileFcjFixture()).pkg as Package;
      await untilSemantic(harness.handlerFor(first), request);
      const written = fcjLastSyncedAtOf(harness.registry, first);
      expect(written).toBeDefined();
      await new Promise((resolve) => setTimeout(resolve, 20));
      // A fresh package instance builds again, reusing the stored vectors.
      const second = (await compileFcjFixture()).pkg as Package;
      await untilSemantic(harness.handlerFor(second), request);
      expect(fcjLastSyncedAtOf(harness.registry, second)).toBe(written);
   });

   it("has no last sync time before any vector is written", async () => {
      const { pkg } = await compileFcjFixture();
      expect(
         fcjLastSyncedAtOf(harness.registry, pkg as Package),
      ).toBeUndefined();
   });

   it("says lexical, not semantic, when no embedding provider is configured", async () => {
      _setEmbeddingProviderForTests(null);
      const { pkg } = await compileFcjFixture();
      const { payload } = await pollFor(
         () =>
            callPayload(harness.handlerFor(pkg), {
               search_targets: [
                  { target_type: "dimension", search_text: "city" },
               ],
               scopes,
            }),
         (out) => out.payload.retrieval !== "indexing",
         5_000,
      );
      expect(payload.engine).toBe("fcj");
      expect(payload.retrieval).toBe("lexical");
      expect(payload.returned).toBeGreaterThan(0);
   });

   it("ranks named queries alone for a query target", async () => {
      _setEmbeddingProviderForTests(null);
      const { pkg } = await compileFcjFixture(
         {
            "shop.malloy": `${FCJ_FILES["shop.malloy"]}
#(doc) Fulfilled order revenue, month by month.
query: monthly_fulfilled_revenue is orders -> {
  group_by: start_date.month
  aggregate: net_sales
}
`,
         },
         {},
      );
      const { payload } = await pollFor(
         () =>
            callPayload(harness.handlerFor(pkg), {
               search_targets: [
                  { target_type: "query", search_text: "fulfilled revenue" },
               ],
               scopes,
            }),
         (out) => out.payload.retrieval !== "indexing",
         5_000,
      );
      const ids = payload.sources.flatMap(
         (s: { entities?: Array<{ entity_id: string }> }) =>
            (s.entities ?? []).map((e) => e.entity_id),
      );
      // The view `fulfilled_sales` shares the words; a query target skips it.
      expect(ids).toEqual(["query:orders:monthly_fulfilled_revenue"]);
   });

   it("answers a listing from the package's entity index, not from the engine", async () => {
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      const { payload } = await callPayload(handler, {
         search_targets: [{ target_type: "source" }],
         scopes,
      });
      expect(payload.engine).toBeUndefined();
      // A listing: one card per model file a source resolves in,
      // so `orders` (shop.malloy, imported by reports.malloy) is two of nine.
      expect(payload.sources.length).toBe(9);
   });

   it("runs the six boxes: one pick call per kept source, one ordering call, rows in order, and the order the ordering call gave", async () => {
      // Each pick call picks its first candidate for every target it lists;
      // the ordering call puts the last source first.
      const chat = scriptedChat((prompt) => {
         if (prompt.includes("<sources>")) {
            const n = [...prompt.matchAll(/^\[(\d+)\] /gm)].map((m) =>
               Number(m[1]),
            );
            return JSON.stringify({ sources: [...n].reverse() });
         }
         const targets = [...prompt.matchAll(/^Target (\d+) /gm)].map((m) =>
            Number(m[1]),
         );
         const first = /^ {2}\[(\d+)\] /m.exec(prompt)?.[1];
         return JSON.stringify({
            picks: targets.map((t) => ({
               target: t,
               candidates: first ? [Number(first)] : [],
            })),
         });
      });
      harness.registry.chat.override(chat.model);
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
               { target_type: "dimension", search_text: "start date" },
            ],
            scopes,
            user_prompt: "How many flights started each day?",
         };
         await pollUntilBuilt(handler, request);
         const before = chat.prompts.length;
         const { payload } = await callPayload(handler, request, full);
         const sent = chat.prompts.slice(before);
         const kept = payload.retrieval_trace_full.fcj.group.kept;
         expect(kept.length).toBeGreaterThan(1);
         expect(kept.length).toBeLessThanOrEqual(7);
         // One pick call per kept source, and one ordering call.
         expect(sent.filter((p) => p.includes("<targets>"))).toHaveLength(
            kept.length,
         );
         expect(sent.filter((p) => p.includes("<sources>"))).toHaveLength(1);
         // The question reaches both kinds of call.
         expect(
            sent.every((p) => p.includes("How many flights started each day?")),
         ).toBe(true);
         expect(
            payload.retrieval_trace.stages.map((s: { name: string }) => s.name),
         ).toEqual([
            "authorize",
            "queries",
            "search",
            "group",
            "rerank",
            "format",
         ]);
         const rerank = payload.retrieval_trace_full.fcj.rerank;
         expect(rerank).toMatchObject({ mode: "judged", order: "ordered" });
         // Served in the ordering call's order: box 4's, reversed (less any
         // source whose pick was empty).
         const served = rerank.sources.map((s: { source: string }) => s.source);
         expect(served).toEqual(
            kept
               .map((k: { source: string }) => k.source)
               .reverse()
               .filter((s: string) => served.includes(s)),
         );
      } finally {
         harness.registry.chat.reset();
      }
   });

   it("serves search's top matches with a warning, not an error, when every pick call fails", async () => {
      const chat = scriptedChat((prompt) => {
         if (prompt.includes("<targets>")) throw new Error("model down");
         return JSON.stringify({ sources: [1] });
      });
      harness.registry.chat.override(chat.model);
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
            ],
            scopes,
         };
         await pollUntilBuilt(handler, request);
         const { isError, payload } = await callPayload(handler, request, full);
         expect(isError).toBe(false);
         expect(payload.sources.length).toBeGreaterThan(0);
         expect(payload.warnings[0]).toStartWith(
            "The final ranking step was unavailable, so these results are the top few search matches without it.",
         );
         expect(payload.retrieval_trace_full.fcj.rerank.mode).toBe("degraded");
         // The typed signal a client branches on, not the warning's text.
         expect(payload.ranking).toBe("search");
         // Two attempts per pick call.
         expect(
            payload.retrieval_trace_full.fcj.rerank.calls.every(
               (c: { attempts: number; outcome: string }) =>
                  c.attempts === 2 && c.outcome === "failed",
            ),
         ).toBe(true);
      } finally {
         harness.registry.chat.reset();
      }
   });
   it("carries the stale-package note on a ranked answer", async () => {
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(
         pkg,
         new Map([
            [
               "fixture",
               {
                  message: "line 3: missing ')'",
                  failedAt: "2026-08-13T00:00:00.000Z",
               },
            ],
         ]),
      );
      const { payload } = await untilSemantic(handler, {
         search_targets: [
            { target_type: "measure", search_text: "number of flights" },
         ],
         scopes,
      });
      expect(payload.warnings.join(" ")).toContain("STALE");
      expect(payload.warnings.join(" ")).toContain("reload_package");
   });

   it("returns an error, never a keyword answer, when the embedding provider fails after the index is built", async () => {
      let down = false;
      _setEmbeddingProviderForTests(
         new EmbeddingProvider(
            {
               apiKey: "test",
               model: "stub-model",
               baseUrl: "https://stub.example.com/v1",
               minSimilarity: DEFAULT_EMBEDDING_MIN_SIMILARITY,
            },
            (async (_url: RequestInfo | URL, init?: RequestInit) => {
               if (down) return new Response("down", { status: 500 });
               const body = JSON.parse(String(init?.body)) as {
                  input: string[];
               };
               return new Response(
                  JSON.stringify({
                     data: body.input.map((text, index) => ({
                        index,
                        embedding: embedText(text),
                     })),
                  }),
                  { status: 200 },
               );
            }) as typeof fetch,
         ),
      );
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      const request = {
         search_targets: [
            { target_type: "measure", search_text: "number of flights" },
         ],
         scopes,
      };
      await untilSemantic(handler, request);
      down = true;
      const { isError, payload } = await callPayload(handler, request);
      expect(isError).toBe(true);
      expect(payload.retrieval).toBe("error");
      expect(payload.retrieval_reason).toBe("provider-error");
      expect(payload.sources).toEqual([]);
   });

   it("stops at maxCallsPerRequest, sends no call past it, and still answers", async () => {
      const chat = scriptedChat(() => JSON.stringify({ picks: [] }));
      harness.registry.chat.override(chat.model, {
         maxCallsPerRequest: 1,
         concurrency: 1,
      });
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "sales amount" },
               { target_type: "measure", search_text: "number of races" },
               { target_type: "measure", search_text: "number of flights" },
            ],
            scopes,
         };
         // The build may have used the chat model; count from here.
         await pollUntilBuilt(handler, request);
         const before = chat.prompts.length;
         const { isError } = await callPayload(handler, request);
         expect(isError).toBe(false);
         expect(chat.prompts.length - before).toBeLessThanOrEqual(1);
      } finally {
         harness.registry.chat.reset();
      }
   });
});

describe("fcj request deadline", () => {
   it("answers every target as unresolved, naming a narrower scope, when the search runs out of time", async () => {
      const reply = JSON.stringify({
         picks: [{ target: 1, candidates: [1] }],
      });
      // The judge answers, but only after the deadline has passed.
      const chat = scriptedChat((prompt) =>
         prompt.includes("<targets>")
            ? new Promise((resolve) => setTimeout(() => resolve(reply), 1_000))
            : reply,
      );
      harness.registry.chat.override(chat.model);
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
               { target_type: "dimensional_value", search_text: "Denver" },
            ],
            scopes,
         };
         await pollUntilBuilt(handler, request);
         harness.registry.searchDeadlineMs = 200;
         const { payload } = await callPayload(handler, request);
         expect(payload.sources).toEqual([]);
         expect(payload.unresolved_targets).toEqual([
            {
               target_index: 0,
               target_type: "measure",
               search_text: "number of flights",
            },
            {
               target_index: 1,
               target_type: "dimensional_value",
               search_text: "Denver",
            },
         ]);
         expect(payload.warnings.at(-1)).toBe(
            "The search ran out of time after 0.2 seconds, so no target was answered. Search again with a narrower scope: name the source in scopes[].source, and for a value its field in scopes[].entity_name, or send fewer targets.",
         );
      } finally {
         harness.registry.searchDeadlineMs = undefined;
         // Let the abandoned judge call finish before the next test.
         await new Promise((resolve) => setTimeout(resolve, 1_100));
         harness.registry.chat.reset();
      }
   });

   it("cancels the judge call that was still running at the deadline", async () => {
      const reply = JSON.stringify({ picks: [] });
      const base = scriptedChat(() => reply).model;
      let judgeSignal: AbortSignal | undefined;
      const hanging: ChatModel = {
         provider: base.provider,
         model: base.model,
         complete: (req) => base.complete(req),
         completeJson: (req) => {
            if (!req.prompt.includes("<targets>"))
               return base.completeJson(req);
            judgeSignal = req.signal;
            // Never answers on its own: only an abort ends it.
            return new Promise((_resolve, reject) =>
               req.signal?.addEventListener("abort", () =>
                  reject(req.signal?.reason),
               ),
            );
         },
      };
      harness.registry.chat.override(hanging);
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
            ],
            scopes,
         };
         harness.registry.searchDeadlineMs = 200;
         await pollUntilBuilt(handler, request);
         const { payload } = await callPayload(handler, request);
         expect(payload.unresolved_targets).toHaveLength(1);
         expect(judgeSignal?.aborted).toBe(true);
      } finally {
         harness.registry.searchDeadlineMs = undefined;
         harness.registry.chat.reset();
      }
   });

   it("stops the search when the client cancels the call", async () => {
      const reply = JSON.stringify({ picks: [] });
      const base = scriptedChat(() => reply).model;
      const judgeSignals: AbortSignal[] = [];
      const hanging: ChatModel = {
         ...base,
         complete: (req) => base.complete(req),
         completeJson: (req) => {
            if (!req.prompt.includes("<targets>"))
               return base.completeJson(req);
            if (req.signal) judgeSignals.push(req.signal);
            return new Promise((_resolve, reject) =>
               req.signal?.addEventListener("abort", () =>
                  reject(req.signal?.reason),
               ),
            );
         },
      };
      harness.registry.chat.override(hanging);
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
            ],
            scopes,
         };
         // A hanging judge holds a built index's answer until the deadline.
         harness.registry.searchDeadlineMs = 200;
         await pollUntilBuilt(handler, request);
         harness.registry.searchDeadlineMs = undefined;
         const before = judgeSignals.length;
         const client = new AbortController();
         const call = callPayload(handler, request, { signal: client.signal });
         await pollUntil(() => judgeSignals.length > before);
         client.abort();
         const { payload } = await call;
         expect(judgeSignals.at(-1)?.aborted).toBe(true);
         expect(payload.unresolved_targets).toHaveLength(1);
         expect(payload.warnings.at(-1)).toBe(
            "The call was cancelled before the search finished, so no target was answered.",
         );
      } finally {
         harness.registry.searchDeadlineMs = undefined;
         harness.registry.chat.reset();
      }
   });

   it("starts no search for a call already cancelled when it arrives", async () => {
      const reply = JSON.stringify({ picks: [] });
      const base = scriptedChat(() => reply).model;
      let judged = 0;
      harness.registry.chat.override({
         ...base,
         completeJson: (req) => {
            if (req.prompt.includes("<targets>")) judged += 1;
            return base.completeJson(req);
         },
      });
      try {
         const { pkg } = await compileFcjFixture();
         const handler = harness.handlerFor(pkg);
         const request = {
            search_targets: [
               { target_type: "measure", search_text: "number of flights" },
            ],
            scopes,
         };
         await pollUntilBuilt(handler, request);
         const before = judged;
         const client = new AbortController();
         client.abort();
         const { payload } = await callPayload(handler, request, {
            signal: client.signal,
         });
         expect(judged).toBe(before);
         expect(payload.warnings.at(-1)).toBe(
            "The call was cancelled before the search finished, so no target was answered.",
         );
      } finally {
         harness.registry.chat.reset();
      }
   });
});

/** Ask until the index is built, whatever the first answers say. */
async function pollUntilBuilt(
   handler: ReturnType<SemanticHarness["handlerFor"]>,
   request: Record<string, unknown>,
) {
   for (let i = 0; i < 100; i++) {
      const { payload } = await callPayload(handler, request);
      if (payload.retrieval !== "indexing") return;
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
   throw new Error("the index was not built in time");
}

/** Fifteen targets over every island of the fixture. */
const FIFTEEN = [
   ["measure", "number of flights"],
   ["dimension", "start date"],
   ["dimension", "region name"],
   ["dimension", "airport name"],
   ["dimension", "city name"],
   ["measure", "sales amount"],
   ["measure", "net sales"],
   ["measure", "number of races"],
   ["dimension", "order is fulfilled"],
   ["dimension", "reseller order"],
   ["view", "fulfilled sales"],
   ["measure", "number of cities"],
   ["dimension", "arrival airport"],
   ["dimension", "customer email"],
   ["source", "scheduled flights"],
].map(([target_type, search_text]) => ({ target_type, search_text }));

const summary = {
   requestInfo: { headers: { "x-publisher-retrieval-trace": "summary" } },
};
type Payload = {
   sources: Array<{ entities?: Array<{ entity_id: string }> }>;
   next_offset?: number;
   total_available: number;
   returned: number;
   warnings?: string[];
   retrieval_trace: { stages: Array<{ name: string }> };
   error?: string;
};
const stageNames = (p: Payload) => p.retrieval_trace.stages.map((s) => s.name);
const entityIds = (p: Payload) =>
   p.sources.flatMap((s) => (s.entities ?? []).map((e) => e.entity_id));

describe("fcj paging", () => {
   /** A ready handler and the complete result, all on one page. */
   async function ready() {
      harness.registry.heldResults.clear();
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      const call = async (extra: Record<string, unknown>) =>
         (
            await callPayload(
               handler,
               { search_targets: FIFTEEN, scopes, ...extra },
               summary,
            )
         ).payload as Payload;
      const complete = (
         await untilSemantic(
            handler,
            { search_targets: FIFTEEN, scopes, limit: 150 },
            summary,
         )
      ).payload as Payload;
      expect(complete.next_offset).toBeUndefined();
      // Nothing to come back for, so nothing is held.
      expect(harness.registry.heldResults.size).toBe(0);
      return { call, complete, half: Math.ceil(complete.sources.length / 2) };
   }

   it("pages a fifteen-target result: page 1 and page 2 together are the complete result", async () => {
      const { call, complete, half } = await ready();
      expect(complete.sources.length).toBeGreaterThan(2);
      const one = await call({ limit: half });
      expect(one.returned).toBe(half);
      expect(one.total_available).toBe(complete.sources.length);
      expect(one.next_offset).toBe(half);
      expect(one.warnings!.join(" ")).toContain(
         `offset: ${half} (next_offset)`,
      );
      const two = await call({ limit: half, offset: one.next_offset });
      expect(two.next_offset).toBeUndefined();
      expect([...one.sources, ...two.sources]).toEqual(complete.sources);
      expect([...entityIds(one), ...entityIds(two)]).toEqual(
         entityIds(complete),
      );
   });

   it("serves a later page from the held result without running a stage", async () => {
      const { call, half } = await ready();
      const one = await call({ limit: half });
      expect(stageNames(one)).toEqual([
         "authorize",
         "queries",
         "search",
         "group",
         "rerank",
         "format",
      ]);
      const two = await call({ limit: half, offset: one.next_offset });
      expect(stageNames(two)).toEqual(["format"]);
      expect((two.warnings ?? []).join(" ")).not.toContain("ran again");
   });

   it("runs the search again, and says so, when the held result is gone", async () => {
      const { call, complete, half } = await ready();
      const one = await call({ limit: half });
      harness.registry.heldResults.clear();
      const two = await call({ limit: half, offset: one.next_offset });
      expect(stageNames(two)).toContain("rerank");
      expect(two.warnings!.join(" ")).toContain(
         "No held result matched this offset, so the search ran again",
      );
      // With no judge the run is deterministic, so the page still lines up.
      expect([...one.sources, ...two.sources]).toEqual(complete.sources);
   });

   it("never serves one caller's held result to a request with other givens", async () => {
      const { call, half } = await ready();
      const one = await call({ limit: half, givens: { region: "west" } });
      const other = await call({
         limit: half,
         offset: one.next_offset,
         givens: { region: "east" },
      });
      expect(stageNames(other)).toContain("search");
      expect(other.warnings!.join(" ")).toContain("ran again");
      const none = await call({ limit: half, offset: one.next_offset });
      expect(stageNames(none)).toContain("search");
      const same = await call({
         limit: half,
         offset: one.next_offset,
         givens: { region: "west" },
      });
      expect(stageNames(same)).toEqual(["format"]);
   });

   it("pages one source's fields with entity_offset, past the cap a caller cannot raise", async () => {
      await ready();
      const { pkg } = await compileFcjFixture();
      const listing = (limit: number, entity_offset?: number) =>
         callPayload(harness.handlerFor(pkg), {
            search_targets: [{ target_type: "dimension" }],
            scopes: [{ ...scopes[0], source: "flights" }],
            limit,
            ...(entity_offset === undefined ? {} : { entity_offset }),
         });
      // Two sources can each hold a field of the same name, so key by both.
      const names = (p: {
         sources: {
            source_info: { resource_id: { source: string } };
            entities?: { name: string }[];
         }[];
      }) =>
         p.sources.flatMap((s) =>
            (s.entities ?? []).map(
               (e) => `${s.source_info.resource_id.source}.${e.name}`,
            ),
         );
      // The whole listing in one page, to compare the paged walk against.
      const { payload: whole } = await listing(150);
      expect(whole.next_entity_offset).toBeUndefined();
      const everything = names(whole);
      expect(everything.length).toBeGreaterThan(6);

      const walked: string[] = [];
      let next: number | undefined;
      let pages = 0;
      do {
         const { payload } = await listing(3, next);
         expect(payload.error).toBeUndefined();
         expect(payload).not.toHaveProperty("next_offset");
         walked.push(...names(payload));
         next = payload.next_entity_offset;
         pages += 1;
      } while (next !== undefined && pages < 100);
      // Every field once, in the same order, and the walk ended.
      expect(walked).toEqual(everything);
      expect(pages).toBe(Math.ceil(everything.length / 3));
   });
});

describe("a package removed while its index builds", () => {
   // Reads an earlier spec stored would be reused, not read.
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   afterAll(() => (harness.registry.valueFetcherOverride = fcjValueFetcher));

   it("stops the build, keeps no state, and leaves no stored value behind", async () => {
      const { pkg } = await compileFcjFixture();
      let served: unknown = pkg;
      const environment = {
         getPackage: async () => pkg,
         peekPackage: () => served,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
      };
      const store: PackageLookup & EnvironmentPeek = {
         getEnvironment: async () => environment as unknown as Environment,
         peekEnvironment: () => environment as unknown as Environment,
      };
      const asked: string[] = [];
      harness.registry.valueFetcherOverride = async (req) => {
         asked.push(req.source);
         // The package is deleted during its first value read.
         served = undefined;
         return fcjValueFetcher(req);
      };
      kickFcjBuild({
         registry: harness.registry,
         environmentStore: store,
         catalog: { getDuckDbConnection: () => harness.db },
         environmentName: "env",
         packageName: "fixture",
         pkg: pkg as Package,
      });
      expect(
         await pollUntil(
            () => fcjStateOf(harness.registry, pkg as Package) === undefined,
            5_000,
         ),
      ).toBe(true);
      // The read in flight finished; no other dimension was read.
      expect(asked).toEqual(["cities"]);
      for (const table of ENGINE_TABLES) {
         const rows = await harness.db.all(
            `SELECT 1 FROM ${table} WHERE environment_name = 'env' AND package_name = 'fixture'`,
         );
         expect([table, rows.length]).toEqual([table, 0]);
      }
   });
});

describe("a package replaced while its index builds", () => {
   // Reads an earlier spec stored would be reused, not read.
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   afterAll(() => (harness.registry.valueFetcherOverride = fcjValueFetcher));

   /** Rows per engine table for the fixture package. */
   async function rowCounts(): Promise<Record<string, number>> {
      const out: Record<string, number> = {};
      for (const table of ENGINE_TABLES) {
         const rows = await harness.db.all(
            `SELECT 1 FROM ${table} WHERE environment_name = 'env' AND package_name = 'fixture'`,
         );
         out[table] = rows.length;
      }
      return out;
   }

   it("leaves the stored rows the replacement shares, and the replacement reuses them", async () => {
      const first = await compileFcjFixture();
      const second = await compileFcjFixture();
      // The replacement that finally builds changes one field's doc, so a
      // kept row must be refused where its input changed.
      const edited = FCJ_FILES["reports.malloy"]!.replace(
         "#(doc) Number of races.",
         "#(doc) Number of races run.",
      );
      expect(edited).not.toBe(FCJ_FILES["reports.malloy"]);
      const third = await compileFcjFixture({
         ...FCJ_FILES,
         "reports.malloy": edited,
      });
      let served: unknown = first.pkg;
      const environment = {
         getPackage: async () => served,
         peekPackage: () => served,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
      };
      const store: PackageLookup & EnvironmentPeek = {
         getEnvironment: async () => environment as unknown as Environment,
         peekEnvironment: () => environment as unknown as Environment,
      };
      const kick = (pkg: unknown) =>
         kickFcjBuild({
            registry: harness.registry,
            environmentStore: store,
            catalog: { getDuckDbConnection: () => harness.db },
            environmentName: "env",
            packageName: "fixture",
            pkg: pkg as Package,
         });
      const ready = (pkg: unknown) =>
         pollUntil(
            () =>
               fcjStateOf(harness.registry, pkg as Package)?.status === "ready",
            10_000,
         );

      // A first build stores the package's rows.
      kick(first.pkg);
      expect(await ready(first.pkg)).toBe(true);
      const stored = await rowCounts();
      expect(stored.catalog_embeddings).toBeGreaterThan(0);

      // A save replaces the package while the next build reads values: the
      // same package name, a new package object. Forget one stored read so
      // the build reads it again, which is where it is replaced; the other
      // read must survive.
      expect(stored.dimension_value_reads).toBeGreaterThan(1);
      await harness.db.run(
         "DELETE FROM dimension_value_reads WHERE environment_name = 'env' AND package_name = 'fixture' AND dimension_key LIKE '%cities%'",
      );
      const before = await rowCounts();
      expect(before.dimension_value_reads).toBe(
         stored.dimension_value_reads - 1,
      );
      served = second.pkg;
      harness.registry.valueFetcherOverride = async (req) => {
         served = third.pkg;
         return fcjValueFetcher(req);
      };
      kick(second.pkg);
      expect(
         await pollUntil(
            () =>
               fcjStateOf(harness.registry, second.pkg as Package) ===
               undefined,
            10_000,
         ),
      ).toBe(true);
      harness.registry.valueFetcherOverride = fcjValueFetcher;
      // Every stored row is still there: the stopped build deleted none.
      expect(await rowCounts()).toEqual(before);

      // The replacement's build embeds again only the rows whose text the
      // edited doc changed, and reuses every other stored vector.
      const hashes = async () =>
         new Map(
            (
               await harness.db.all<{
                  node_key: string;
                  facet: string;
                  content_hash: string;
               }>(
                  "SELECT node_key, facet, content_hash FROM catalog_embeddings WHERE environment_name = 'env' AND package_name = 'fixture'",
               )
            ).map((r) => [`${r.node_key} ${r.facet}`, r.content_hash]),
         );
      const old = await hashes();
      kick(third.pkg);
      expect(await ready(third.pkg)).toBe(true);
      const state = fcjStateOf(harness.registry, third.pkg as Package);
      const report = state?.status === "ready" ? state.index.report : undefined;
      const now = await hashes();
      const changed = [...now.keys()].filter((k) => old.get(k) !== now.get(k));
      expect(changed.length).toBeGreaterThan(0);
      expect(changed.every((k) => k.includes("race_count"))).toBe(true);
      expect(report?.vectors.embedded).toBe(changed.length);
      expect(report?.vectors.reused).toBe(now.size - changed.length);
   });
});

describe("a versioned package republished while its index builds", () => {
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   afterAll(() => (harness.registry.valueFetcherOverride = fcjValueFetcher));

   it("keeps the stored rows while the package has a latest version, even one not loaded yet", async () => {
      const first = await compileFcjFixture();
      const second = await compileFcjFixture();
      let served: unknown = first.pkg;
      let latest: string | null = "1.0.0";
      const environment = {
         getPackage: async () => served,
         peekPackage: () => served,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
         getVersionService: () => ({ latestOf: async () => latest }),
      };
      const store: PackageLookup & EnvironmentPeek = {
         getEnvironment: async () => environment as unknown as Environment,
         peekEnvironment: () => environment as unknown as Environment,
      };
      const kick = (pkg: unknown) =>
         kickFcjBuild({
            registry: harness.registry,
            environmentStore: store,
            catalog: { getDuckDbConnection: () => harness.db },
            environmentName: "env",
            packageName: "fixture",
            pkg: pkg as Package,
         });
      const count = async () =>
         (
            await harness.db.all(
               "SELECT 1 FROM catalog_embeddings WHERE environment_name = 'env' AND package_name = 'fixture'",
            )
         ).length;
      const dropped = (pkg: unknown) =>
         pollUntil(
            () => fcjStateOf(harness.registry, pkg as Package) === undefined,
            10_000,
         );

      kick(first.pkg);
      expect(
         await pollUntil(
            () =>
               fcjStateOf(harness.registry, first.pkg as Package)?.status ===
               "ready",
            10_000,
         ),
      ).toBe(true);
      const stored = await count();
      expect(stored).toBeGreaterThan(0);

      // Version 2.0.0 is published while the next build reads values: the
      // registry names it latest, but it is not loaded yet.
      await harness.db.run(
         "DELETE FROM dimension_value_reads WHERE environment_name = 'env' AND package_name = 'fixture'",
      );
      served = second.pkg;
      harness.registry.valueFetcherOverride = async (req) => {
         served = undefined;
         latest = "2.0.0";
         return fcjValueFetcher(req);
      };
      kick(second.pkg);
      expect(await dropped(second.pkg)).toBe(true);
      expect(await count()).toBe(stored);

      // With no latest left, the package is gone: its rows go with it.
      served = first.pkg;
      harness.registry.valueFetcherOverride = async (req) => {
         served = undefined;
         latest = null;
         return fcjValueFetcher(req);
      };
      await harness.db.run(
         "DELETE FROM dimension_value_reads WHERE environment_name = 'env' AND package_name = 'fixture'",
      );
      harness.registry.engineStates.delete(first.pkg as Package);
      kick(first.pkg);
      expect(await dropped(first.pkg)).toBe(true);
      expect(await count()).toBe(0);
      harness.registry.valueFetcherOverride = fcjValueFetcher;
   });
});

describe("a replaced build that finishes as its name is deleted", () => {
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   afterAll(() => (harness.registry.valueFetcherOverride = fcjValueFetcher));

   /**
    * Build once, then build a package that is replaced while it reads values,
    * with `whileReading` describing the environment at that moment. Returns
    * the stored embedding rows after the first build and after the second.
    */
   async function replacedBuild(
      whileReading: (env: {
         deleting: boolean;
         latestOf: () => Promise<string | null>;
      }) => void,
   ): Promise<{ stored: number; after: number }> {
      const first = await compileFcjFixture();
      const second = await compileFcjFixture();
      let served: unknown = first.pkg;
      const env = {
         deleting: false,
         latestOf: async (): Promise<string | null> => "1.0.0",
      };
      const environment = {
         getPackage: async () => served,
         peekPackage: () => served,
         isDeletingPackage: () => env.deleting,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
         getVersionService: () => ({ latestOf: () => env.latestOf() }),
      };
      const store: PackageLookup & EnvironmentPeek = {
         getEnvironment: async () => environment as unknown as Environment,
         peekEnvironment: () => environment as unknown as Environment,
      };
      const kick = (pkg: unknown) =>
         kickFcjBuild({
            registry: harness.registry,
            environmentStore: store,
            catalog: { getDuckDbConnection: () => harness.db },
            environmentName: "env",
            packageName: "fixture",
            pkg: pkg as Package,
         });
      const count = async () =>
         (
            await harness.db.all(
               "SELECT 1 FROM catalog_embeddings WHERE environment_name = 'env' AND package_name = 'fixture'",
            )
         ).length;
      kick(first.pkg);
      expect(
         await pollUntil(
            () =>
               fcjStateOf(harness.registry, first.pkg as Package)?.status ===
               "ready",
            10_000,
         ),
      ).toBe(true);
      const stored = await count();
      await harness.db.run(
         "DELETE FROM dimension_value_reads WHERE environment_name = 'env' AND package_name = 'fixture'",
      );
      served = second.pkg;
      harness.registry.valueFetcherOverride = async (req) => {
         served = undefined;
         whileReading(env);
         return fcjValueFetcher(req);
      };
      kick(second.pkg);
      expect(
         await pollUntil(
            () =>
               fcjStateOf(harness.registry, second.pkg as Package) ===
               undefined,
            10_000,
         ),
      ).toBe(true);
      harness.registry.valueFetcherOverride = fcjValueFetcher;
      return { stored, after: await count() };
   }

   it("deletes its rows while a delete of the name is under way, though a latest version is still listed", async () => {
      const { stored, after } = await replacedBuild((env) => {
         env.deleting = true;
      });
      expect(stored).toBeGreaterThan(0);
      expect(after).toBe(0);
   });

   it("deletes its rows when the latest version cannot be read", async () => {
      const { stored, after } = await replacedBuild((env) => {
         env.latestOf = async () => {
            throw new Error("the version registry is down");
         };
      });
      expect(stored).toBeGreaterThan(0);
      expect(after).toBe(0);
   });
});

describe("a vector sync that stops", () => {
   const provider = {
      provider: "openai",
      model: "stub",
      dimensions: 3,
      maxBatch: 16,
      minSimilarity: 0,
      queryPrefix: "",
      documentPrefix: "",
      embed: async (texts: string[]) => texts.map(() => [1, 0, 0]),
      embedBatch: async (texts: string[]) => texts.map(() => [1, 0, 0]),
   } as unknown as EmbeddingModel;
   const sync = (rows: VectorRow[], shouldStop?: () => boolean) =>
      syncVectors({
         db: harness.db,
         provider,
         environmentName: "env",
         packageName: "vector-stop",
         rows,
         ...(shouldStop ? { shouldStop } : {}),
      });
   const facets = async () =>
      (
         await harness.db.all<{ facet: string }>(
            "SELECT facet FROM catalog_embeddings WHERE environment_name = 'env' AND package_name = 'vector-stop' ORDER BY facet",
         )
      ).map((r) => r.facet);
   afterAll(() => deleteEngineRows(harness.db, "env", "vector-stop"));

   it("deletes no stored row it does not want, and a finished one does", async () => {
      const derived = { node: "a", facet: "derived", text: "alpha" };
      await sync([derived, { node: "a", facet: "q1", text: "what is alpha" }]);
      expect(await facets()).toEqual(["derived", "q1"]);
      // A stopped build lacked the questions: it must not delete their rows.
      await sync([derived], () => true);
      expect(await facets()).toEqual(["derived", "q1"]);
      await sync([derived]);
      expect(await facets()).toEqual(["derived"]);
   });
});

describe("a cached index-time step that stops", () => {
   // Answers every item of a batch with one question.
   const chat = {
      provider: "openai",
      model: "stub",
      completeJson: async <T>(req: {
         prompt: string;
         validate: (v: unknown) => T;
      }) => {
         const count = req.prompt
            .split("\n")
            .filter((l) => /^\d+\./.test(l)).length;
         const results = Array.from({ length: count }, (_, i) => ({
            index: i + 1,
            questions: ["q"],
         }));
         return { value: req.validate({ results }) };
      },
   } as unknown as ChatModel;
   const run = (keys: string[], shouldStop?: () => boolean) =>
      generateCached<string[]>({
         db: harness.db,
         table: "node_questions",
         environmentName: "env",
         packageName: "cache-stop",
         items: keys.map((k) => ({ key: k, inputHash: k, line: k })),
         chat,
         instructions: "i",
         render: (lines) => lines.map((l, i) => `${i + 1}. ${l}`).join("\n"),
         validate: (value, count) => {
            const out = new Map<number, string[]>();
            for (const r of (value as { results: { index: number }[] }).results)
               if (r.index <= count) out.set(r.index, ["q"]);
            return out;
         },
         batchSize: 10,
         concurrency: 1,
         maxTokensPerItem: 10,
         budget: new SyncRequestBudget(10),
         ...(shouldStop ? { shouldStop } : {}),
      });
   const keys = async () =>
      (
         await harness.db.all<{ item_key: string }>(
            "SELECT item_key FROM node_questions WHERE environment_name = 'env' AND package_name = 'cache-stop' ORDER BY item_key",
         )
      ).map((r) => r.item_key);
   afterAll(() => deleteEngineRows(harness.db, "env", "cache-stop"));

   it("deletes no stored item it lacks, and a running one does", async () => {
      await run(["a", "b"]);
      expect(await keys()).toEqual(["a", "b"]);
      // A stopping build with an older item set must not delete b.
      await run(["a"], () => true);
      expect(await keys()).toEqual(["a", "b"]);
      await run(["a"]);
      expect(await keys()).toEqual(["a"]);
   });
});

describe("a bind that serves new data", () => {
   // Reads an earlier spec stored would be reused, not read.
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   // A spec that fails partway can leave a rebuild queued, which would read
   // with the next spec's fetcher and store reads it then reuses. Drain the
   // queue, including any rebuild a landing one queues behind itself.
   afterEach(async () => {
      while (harness.registry.embeddingSyncQueue.size > 0) {
         await harness.registry.embeddingSyncQueue.idle();
      }
   });
   afterAll(() => (harness.registry.valueFetcherOverride = fcjValueFetcher));
   const ask = {
      search_targets: [
         { target_type: "measure", search_text: "number of flights" },
      ],
      scopes,
   };

   /**
    * The fixture, its `cities` reading a bound extract generation
    * (`generation.now`) and `flights` reading none, with a fetcher that
    * counts each source's reads, waiting on `gate` while it is set.
    */
   async function bound() {
      const { pkg } = await compileFcjFixture();
      const generation = { now: "g1" };
      (pkg as Record<string, unknown>).materialization = () => ({
         indexedDataIdentity: (f: { sourceName: string }) =>
            f.sourceName === "cities" ? generation.now : "",
      });
      const reads = { cities: 0, flights: 0 };
      const control: { gate?: Promise<void> } = {};
      harness.registry.valueFetcherOverride = async (req) => {
         if (req.source === "cities" || req.source === "flights") {
            reads[req.source] += 1;
         }
         await control.gate;
         return fcjValueFetcher(req);
      };
      const environment = {
         getPackage: async () => pkg,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
      };
      const args = {
         registry: harness.registry,
         environmentStore: {
            getEnvironment: async () => environment as unknown as Environment,
         },
         catalog: { getDuckDbConnection: () => harness.db },
         environmentName: "env",
         packageName: "fixture",
         pkg: pkg as Package,
      };
      const landed = () =>
         pollUntil(() => {
            const state = fcjStateOf(harness.registry, pkg as Package);
            return state?.status === "ready" && !state.rebuilding;
         }, 5_000);
      return { pkg, generation, reads, control, args, landed };
   }

   it("builds the index again behind the one serving, reading only the dimension whose bound data changed", async () => {
      const { pkg, generation, reads, args, landed } = await bound();
      await untilSemantic(harness.handlerFor(pkg), ask);
      expect(reads).toEqual({ cities: 1, flights: 1 });

      generation.now = "g2";
      refreshValuesAfterBind(args, () => true);
      expect(await landed()).toBe(true);
      expect(reads).toEqual({ cities: 2, flights: 1 });

      // Nothing changed since: the rebuild reads nothing.
      refreshValuesAfterBind(args, () => true);
      expect(await landed()).toBe(true);
      expect(reads).toEqual({ cities: 2, flights: 1 });
   });

   it("re-reads a live-source dimension once its package window passes, on the next request (freshness v1)", async () => {
      const { pkg, reads, args, landed } = await bound();
      // `flights` reads no stored table: it refreshes on the package
      // default window. `cities` follows its bound data, unchanged.
      (pkg as Record<string, unknown>).getMaterializationConfig = () => ({
         freshness: { window: "1h" },
      });
      // A frozen clock, so a slow runner cannot make the read due early.
      const start = Date.now();
      setSystemTime(new Date(start));
      try {
         await untilSemantic(harness.handlerFor(pkg), ask);
         expect(reads).toEqual({ cities: 1, flights: 1 });
         const state = fcjStateOf(harness.registry, pkg as Package);
         const dueAt =
            state?.status === "ready" ? state.valuesDueAt : undefined;
         expect(dueAt).toBe(start + 3_600_000);

         // Not due yet: a request rebuilds nothing.
         kickFcjBuild(args);
         expect(await landed()).toBe(true);
         expect(reads).toEqual({ cities: 1, flights: 1 });

         // Past the window: the next request reads the live dimension again.
         setSystemTime(new Date(start + 3_600_000 + 1));
         kickFcjBuild(args);
         expect(await landed()).toBe(true);
         expect(reads).toEqual({ cities: 1, flights: 2 });
      } finally {
         setSystemTime();
      }
   });

   it("does nothing when the bind reaches no indexed dimension, or value search is off", async () => {
      const { pkg, generation, reads, args } = await bound();
      await untilSemantic(harness.handlerFor(pkg), ask);
      const before = fcjStateOf(harness.registry, pkg as Package);
      generation.now = "g2";
      // Asked with the package's indexed dimensions.
      const asked: unknown[] = [];
      refreshValuesAfterBind(args, (fields) => {
         asked.push(...fields);
         return false;
      });
      expect(asked).toContainEqual({
         modelPath: "travel.malloy",
         sourceName: "cities",
         fieldName: "city",
      });
      const retrieval = (
         pkg as { getRetrievalSettings: () => unknown }
      ).getRetrievalSettings() as { fcj: Record<string, unknown> };
      (pkg as Record<string, unknown>).getRetrievalSettings = () => ({
         ...retrieval,
         fcj: { ...retrieval.fcj, values: false },
      });
      refreshValuesAfterBind(args, () => true);
      expect(fcjStateOf(harness.registry, pkg as Package)).toBe(before);
      expect(reads).toEqual({ cities: 1, flights: 1 });
   });

   it("does nothing when the operator turned value search off", async () => {
      const { pkg, generation, reads, args } = await bound();
      await untilSemantic(harness.handlerFor(pkg), ask);
      const before = fcjStateOf(harness.registry, pkg as Package);
      generation.now = "g2";
      let asked = false;
      const config = loadedRetrievalConfig();
      setRetrievalConfig({ ...config, dimensionValues: { enabled: false } });
      try {
         refreshValuesAfterBind(args, () => (asked = true));
      } finally {
         setRetrievalConfig(config);
      }
      expect(asked).toBe(false);
      expect(fcjStateOf(harness.registry, pkg as Package)).toBe(before);
      expect(reads).toEqual({ cities: 1, flights: 1 });
   });

   it("builds again once a build that may have read before the bind lands", async () => {
      const { generation, reads, control, args, landed } = await bound();
      let open = () => {};
      control.gate = new Promise((resolve) => (open = resolve));
      kickFcjBuild(args);
      expect(
         await pollUntil(() => reads.cities + reads.flights > 0, 5_000),
      ).toBe(true);
      generation.now = "g2";
      refreshValuesAfterBind(args, () => true);
      control.gate = undefined;
      open();
      expect(await landed()).toBe(true);
      expect(
         await pollUntil(
            () => reads.cities === 2 && reads.flights === 1,
            5_000,
         ),
      ).toBe(true);
      expect(await landed()).toBe(true);
   });
   /**
    * Put the ready index in the state a rebuild that failed leaves: the
    * old index serving, due again after `waitMs`.
    */
   function failedRebuild(pkg: unknown, waitMs: number) {
      const state = fcjStateOf(harness.registry, pkg as Package);
      if (state?.status !== "ready") throw new Error("not ready");
      harness.registry.engineStates.set(pkg as Package, {
         ...state,
         rebuildAt: Date.now() + waitMs,
         rebuildFailures: 1,
         rebuildError: "the provider failed",
      });
      return fcjStateOf(harness.registry, pkg as Package);
   }

   it("waits out a failed rebuild's cool-down, then reads the new data once it is due", async () => {
      const { pkg, generation, reads, args, landed } = await bound();
      await untilSemantic(harness.handlerFor(pkg), ask);
      expect(reads).toEqual({ cities: 1, flights: 1 });
      const waiting = failedRebuild(pkg, PROVIDER_FAILURE_COOLDOWN_MS);

      // The bind lands inside the cool-down: nothing is built.
      generation.now = "g2";
      refreshValuesAfterBind(args, () => true);
      expect(fcjStateOf(harness.registry, pkg as Package)).toBe(waiting);
      expect(reads).toEqual({ cities: 1, flights: 1 });

      // Once it is due, the rebuild reads the dimension whose data changed.
      setSystemTime(new Date(Date.now() + PROVIDER_FAILURE_COOLDOWN_MS + 1));
      try {
         kickFcjBuild(args);
      } finally {
         setSystemTime();
      }
      expect(await landed()).toBe(true);
      expect(reads).toEqual({ cities: 2, flights: 1 });
   });

   it("rebuilds on a bind after a failed rebuild's cool-down is over", async () => {
      const { pkg, generation, reads, args, landed } = await bound();
      await untilSemantic(harness.handlerFor(pkg), ask);
      failedRebuild(pkg, -1);
      generation.now = "g2";
      refreshValuesAfterBind(args, () => true);
      expect(await landed()).toBe(true);
      expect(reads).toEqual({ cities: 2, flights: 1 });
   });
});

describe("a value read the server refused", () => {
   // Reads an earlier spec stored would be reused, not read.
   beforeEach(() => deleteEngineRows(harness.db, "env", "fixture"));
   const CITY = "dimension:cities@travel.malloy:city";
   /** The fixture's Package is typed unknown; the state is keyed by it. */
   const stateOf = (pkg: unknown) =>
      fcjStateOf(harness.registry, pkg as Package);
   const ask = {
      search_targets: [
         { target_type: "measure", search_text: "number of flights" },
      ],
      scopes,
   };
   /** A fetcher whose reads of `cities.city` fail `failures` times, at the query cap. */
   const refusing = (failures: number) => {
      const reads = { city: 0, flights: 0 };
      const fetcher: IndexValueFetcher = async (req) => {
         if (req.source === "flights") reads.flights += 1;
         if (req.source === "cities") {
            reads.city += 1;
            if (reads.city <= failures) {
               throw new ServiceUnavailableError(
                  "Publisher pod is at its maximum concurrent query cap (1).",
               );
            }
         }
         return fcjValueFetcher(req);
      };
      return { reads, fetcher };
   };
   const cityValues = (pkg: unknown) => {
      const state = stateOf(pkg);
      if (state?.status !== "ready") return undefined;
      return state.index.values.values
         .filter((v) => v.dimension === CITY)
         .map((v) => v.value);
   };
   /** Jump past the cool-down, ask once, and wait for the rebuild to land. */
   const askAfterCooldown = async (
      handler: ReturnType<SemanticHarness["handlerFor"]>,
      pkg: unknown,
      waitMs = PROVIDER_FAILURE_COOLDOWN_MS,
   ) => {
      setSystemTime(new Date(Date.now() + waitMs + 1));
      let served;
      try {
         served = await callPayload(handler, ask);
      } finally {
         setSystemTime();
      }
      const landed = await pollUntil(() => {
         const state = stateOf(pkg);
         return state?.status === "ready" && !state.rebuilding;
      }, 5_000);
      expect(landed).toBe(true);
      return served;
   };

   afterAll(() => {
      setSystemTime();
      harness.registry.valueFetcherOverride = fcjValueFetcher;
   });

   it("serves without the values, then reads them again after the cool-down when the first read failed", async () => {
      const { reads, fetcher } = refusing(1);
      harness.registry.valueFetcherOverride = fetcher;
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      await untilSemantic(handler, ask);

      const built = stateOf(pkg);
      expect(built?.status).toBe("ready");
      if (built?.status !== "ready") return;
      expect(built.index.report.values).toMatchObject({
         failed: [
            {
               dimension: CITY,
               reason:
                  "the read failed: Publisher pod is at its maximum concurrent query cap (1).",
            },
         ],
         skipped: [],
      });
      expect(cityValues(pkg)).toEqual([]);
      expect(built.rebuildAt).toBeGreaterThan(Date.now());

      // Inside the cool-down nothing is read again.
      await callPayload(handler, ask);
      expect(reads.city).toBe(1);

      // After it, the old index answers while the rebuild reads the values.
      const served = await askAfterCooldown(handler, pkg);
      expect(served.payload.retrieval).toBe("semantic");
      expect(reads.city).toBe(2);
      expect(cityValues(pkg)).toEqual(["Denver", "Boulder"]);
      const rebuilt = stateOf(pkg);
      expect(rebuilt?.status === "ready" && rebuilt.rebuildAt).toBeUndefined();
      expect(
         rebuilt?.status === "ready" && rebuilt.index.report.values,
      ).toMatchObject({
         failed: [],
      });
   });

   it("keeps serving, reads only the failed dimension again, and doubles the wait each time it fails", async () => {
      const { reads, fetcher } = refusing(Number.POSITIVE_INFINITY);
      harness.registry.valueFetcherOverride = fetcher;
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      await untilSemantic(handler, ask);
      expect(reads).toEqual({ city: 1, flights: 1 });

      for (const round of [2, 3]) {
         const wait = valueRetryDelayMs(round - 1);
         // Just inside the wait, nothing is read.
         setSystemTime(new Date(Date.now() + wait - 1_000));
         try {
            await callPayload(handler, ask);
         } finally {
            setSystemTime();
         }
         expect(reads.city).toBe(round - 1);
         const served = await askAfterCooldown(handler, pkg, wait);
         expect(served.payload.retrieval).toBe("semantic");
         expect(reads.city).toBe(round);
         // The dimension that was read keeps its values and is not read again.
         expect(reads.flights).toBe(1);
         const state = stateOf(pkg);
         expect(state?.status).toBe("ready");
         if (state?.status !== "ready") return;
         expect(state.valueFailures).toBe(round);
         expect(cityValues(pkg)).toEqual([]);
         expect(
            state.index.values.values.some(
               (v) => v.value === "Denver International (DIA)",
            ),
         ).toBe(true);
      }
      expect(valueRetryDelayMs(2)).toBe(2 * PROVIDER_FAILURE_COOLDOWN_MS);
      expect(valueRetryDelayMs(20)).toBe(VALUE_RETRY_MAX_DELAY_MS);
   });

   it("does not read an empty dimension again: no values is an answer, not a failure", async () => {
      let reads = 0;
      harness.registry.valueFetcherOverride = async (req) => {
         if (req.source === "cities") {
            reads += 1;
            return { values: [], truncated: false };
         }
         return fcjValueFetcher(req);
      };
      const { pkg } = await compileFcjFixture();
      const handler = harness.handlerFor(pkg);
      await untilSemantic(handler, ask);
      const state = stateOf(pkg);
      expect(state?.status === "ready" && state.rebuildAt).toBeUndefined();
      setSystemTime(new Date(Date.now() + PROVIDER_FAILURE_COOLDOWN_MS + 1));
      try {
         await callPayload(handler, ask);
      } finally {
         setSystemTime();
      }
      expect(stateOf(pkg)?.status).toBe("ready");
      expect(reads).toBe(1);
   });
});

describe("inScope with sources the caller may not see", () => {
   it("leaves out every node of a dropped source, in each file it resolves in, and nothing else", async () => {
      const { catalog } = await compileFcjFixture();
      const request = {
         environmentName: "env",
         packageName: "fixture",
      } as unknown as Parameters<typeof inScope>[0];
      // `orders` resolves in shop.malloy and, imported, in reports.malloy.
      const allow = inScope(request, {
         droppedSources: new Set([sourceContextKey("shop.malloy", "orders")]),
      });
      const nodes = [...catalog.nodes.values()];
      const hidden = nodes.filter((n) => !allow(n));
      expect(hidden.length).toBeGreaterThan(0);
      expect(hidden.every((n) => n.source === "orders")).toBe(true);
      expect(
         nodes.filter((n) => n.source === "orders").every((n) => !allow(n)),
      ).toBe(true);
      expect(nodes.filter((n) => n.source === "flights").every(allow)).toBe(
         true,
      );
   });
});

describe("inScope under a model_path scope", () => {
   it("admits only the nodes that resolve in the named model file", async () => {
      const { catalog } = await compileFcjFixture();
      const allow = inScope(
         {
            environmentName: "env",
            packageName: "fixture",
            modelPath: "reports.malloy",
         } as unknown as Parameters<typeof inScope>[0],
         { droppedSources: new Set() },
      );
      const nodes = [...catalog.nodes.values()];
      const admitted = nodes.filter((n) => allow(n));
      expect(admitted.length).toBeGreaterThan(0);
      expect(admitted.length).toBeLessThan(nodes.length);
      for (const n of nodes) {
         expect(allow(n)).toBe(n.modelPaths.includes("reports.malloy"));
      }
   });
});

describe("a package's retrieval settings reach box 5", () => {
   const ask = {
      search_targets: [
         { target_type: "measure", search_text: "number of flights" },
      ],
      scopes,
   };
   const picksFirst = () =>
      scriptedChat((prompt) => {
         if (prompt.includes("<sources>")) {
            const n = [...prompt.matchAll(/^\[(\d+)\] /gm)].map((m) =>
               Number(m[1]),
            );
            return JSON.stringify({ sources: n });
         }
         const first = /^ {2}\[(\d+)\] /m.exec(prompt)?.[1];
         return JSON.stringify({
            picks: [{ target: 0, candidates: first ? [Number(first)] : [] }],
         });
      });

   it("sends no chat call when the package sets retrieval.fcj.judge to false, and answers unjudged, warning only of the targets it cut", async () => {
      const chat = picksFirst();
      harness.registry.chat.override(chat.model);
      try {
         const { pkg } = await compileFcjFixture(FCJ_FILES, FCJ_IMPORTS, {
            prompts: {},
            fcj: { ...DEFAULT_FCJ_SETTINGS, judge: false },
         });
         const handler = harness.handlerFor(pkg);
         await pollUntilBuilt(handler, ask);
         const before = chat.prompts.length;
         const { payload } = await callPayload(handler, ask, full);
         expect(chat.prompts.length).toBe(before);
         expect(payload.retrieval_trace_full.fcj.rerank.mode).toBe("unjudged");
         expect(payload.sources.length).toBeGreaterThan(0);
         for (const w of payload.warnings ?? []) {
            expect(w).toStartWith(
               "No ranking model checked these results, so only the top ",
            );
         }
         // The full trace says what each offered node was searched by.
         const indexed = payload.retrieval_trace_full.fcj.indexed as Array<{
            key: string;
            text: string;
            doc_split_by?: string;
         }>;
         const offered = new Set(
            (
               payload.retrieval_trace_full.fcj.search as Array<{
                  candidates: Array<{ key: string }>;
               }>
            ).flatMap((t) => t.candidates.map((c) => c.key)),
         );
         expect(new Set(indexed.map((n) => n.key))).toEqual(offered);
         for (const n of indexed) expect(n.text.length).toBeGreaterThan(0);
      } finally {
         harness.registry.chat.reset();
      }
   });

   it("sends a package's retrieval.prompts.judge text as each pick call's instructions", async () => {
      const chat = picksFirst();
      harness.registry.chat.override(chat.model);
      try {
         const text = "This package's own judge instructions: prefer flights.";
         const { pkg } = await compileFcjFixture(FCJ_FILES, FCJ_IMPORTS, {
            prompts: { judge: { path: "prompts/judge.md", text, hash: "h" } },
         });
         const handler = harness.handlerFor(pkg);
         await pollUntilBuilt(handler, ask);
         const before = chat.prompts.length;
         await callPayload(handler, ask, full);
         const picks = chat.prompts
            .map((p, i) => ({ p, system: chat.systems[i] }))
            .slice(before)
            .filter((c) => c.p.includes("<targets>"));
         expect(picks.length).toBeGreaterThan(0);
         for (const c of picks) expect(c.system).toContain(text);
      } finally {
         harness.registry.chat.reset();
      }
   });
});

describe("box 4 under the request's scope", () => {
   it("offers no joined field the scope refuses: a field name pinned without a source admits only fields of that name", async () => {
      // trips holds an airport_name of its own and reaches airports'
      // through `port`. Pinned to airport_name, the scope admits trips'
      // own field, not port.airport_name: box 4 must read box 1's scope,
      // not an allow-all one.
      const { pkg } = await compileFcjFixture(
         {
            "m.malloy": `
source: airports is duckdb.sql("select 'DEN' as code, 'Denver Intl' as airport_name") extend {
  primary_key: code
}

source: trips is duckdb.sql("select 1 as id, 'DEN' as port_code, 'Denver' as airport_name") extend {
  join_one: port is airports on port.code = port_code
}
`,
         },
         {},
      );
      const handler = harness.handlerFor(pkg);
      const ask = {
         search_targets: [
            { target_type: "dimension", search_text: "airport name" },
         ],
         scopes: [
            {
               environment: "env",
               package: "fixture",
               entity_name: "airport_name",
            },
         ],
      };
      const { payload } = await untilSemantic(handler, ask, full);
      const kept = payload.retrieval_trace_full.fcj.group.kept as Array<{
         source: string;
         offers: Record<string, Array<{ id: string }>>;
      }>;
      const trips = kept.find((k) => k.source === "trips");
      expect(trips?.offers["0"].map((o) => o.id)).toEqual([
         "dimension:trips:airport_name",
      ]);
      // Under an allow-all scope trips would also offer this.
      expect(JSON.stringify(kept)).not.toContain("port.airport_name");
   });
});

describe("unresolvedWarnings", () => {
   const targets = [0, 1, 2, 3].map((index) => ({
      index,
      type: "measure" as const,
      text: `t${index}`,
      kinds: ["measure"],
   }));

   it("tells a target whose hits were all on sources not kept, and one the kept sources did not answer, to search alone; the rest share one warning", () => {
      expect(
         unresolvedWarnings(
            targets,
            { notKept: [1], elsewhere: [1, 2] },
            [1, 2, 3].map((target_index) => ({ target_index })),
         ),
      ).toEqual([
         'Target 2 (measure: "t1") matched only sources this answer leaves out, to keep to the few sources most likely to answer the request. Search for it alone, with scopes[].source set to the source you expect it on.',
         'No field for Target 3 (measure: "t2") was found on the sources returned. They were chosen to answer all your targets together; search for this target alone to look in the others.',
         "No source in this package answered 1 target(s); see unresolved_targets. Rephrase them, ask the user, or answer without them.",
      ]);
   });

   it("says nothing extra for a lone target, which was searched alone already", () => {
      expect(
         unresolvedWarnings([targets[0]], { elsewhere: [0] }, [
            { target_index: 0 },
         ]),
      ).toEqual([
         "No source in this package answered 1 target(s); see unresolved_targets. Rephrase them, ask the user, or answer without them.",
      ]);
   });
});
