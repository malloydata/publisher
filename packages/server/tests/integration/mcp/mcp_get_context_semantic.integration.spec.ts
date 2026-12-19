// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import {
   Notification,
   Request,
   Result,
} from "@modelcontextprotocol/sdk/types.js";
import fs from "fs";
import http from "http";
import { AddressInfo } from "net";
import os from "os";
import path from "path";
import {
   McpE2ETestEnvironment,
   cleanupE2ETestEnvironment,
   setupE2ETestEnvironment,
} from "../../harness/mcp_test_setup";
import { bootMainServer } from "../../harness/main_server";

/**
 * End-to-end coverage of semantic get_context retrieval: the real
 * server, the real DuckDB vector cache, and a deterministic in-test
 * embedding endpoint (letter-bigram bag-of-words vectors, so related
 * phrases genuinely land near each other, no network, no key).
 *
 * The package is a copy of the bundled storefront in an environment of the
 * suite's own, mounted in place: a package loaded here for the first time
 * builds its search index under the embedding provider configured below, and
 * a reload of a package mounted in place recompiles it into a new Package
 * whose index is built again. (The configured `examples` storefront is a
 * published version, which an earlier spec in the process may already have
 * indexed under another provider, and which a reload answers unchanged.)
 */

const ENVIRONMENT_NAME = `semantic-retrieval-${Date.now()}`;
const PACKAGE_NAME = "storefront";
const STOREFRONT = path.resolve(
   __dirname,
   "../../../../../examples/storefront",
);
const DIMS = 64;

/** Deterministic unit vector from letter bigrams. */
function bigramVector(text: string): number[] {
   const v = new Array<number>(DIMS).fill(0);
   const s = ` ${text.toLowerCase().replace(/[^a-z0-9]+/g, " ")} `;
   for (let i = 0; i < s.length - 1; i++) {
      v[(s.charCodeAt(i) * 31 + s.charCodeAt(i + 1)) % DIMS] += 1;
   }
   const norm = Math.sqrt(v.reduce((acc, x) => acc + x * x, 0)) || 1;
   return v.map((x) => x / norm);
}

let env: McpE2ETestEnvironment | null = null;
let mcpClient: Client<Request, Notification, Result>;
let embeddingStub: http.Server;
/** The storefront copy the suite's environment mounts in place. */
let sourceDir = "";
let stubFailing = false;
let stubRequests = 0;
/** Every text the stub was asked to embed, in order. */
const stubInputs: string[] = [];

interface GetContextPayload {
   retrieval?: string;
   retrieval_reason?: string;
   sources?: Array<{
      source_info: { resource_id: { source: string; model_path: string } };
      relevance?: number;
      entities?: Array<{
         entity_type: string;
         name: string;
         relevance?: number;
         code?: string;
      }>;
   }>;
   error?: string;
}

/** The response's entities as one flat list, each tagged with its source. */
function rankedEntities(payload: GetContextPayload) {
   return (payload.sources ?? []).flatMap((card) =>
      (card.entities ?? []).map((entity) => ({
         ...entity,
         source: card.source_info.resource_id.source,
      })),
   );
}

/**
 * One ranked search target against the storefront copy, optionally narrowed
 * to a single source. The target type is not optional: the kinds in play come
 * only from the targets a caller writes, so there is no "search everything"
 * request to inherit and each case names the type its answer should be.
 */
async function callGetContext(target: {
   targetType: string;
   searchText: string;
   source?: string;
   entityName?: string;
}): Promise<GetContextPayload> {
   const result = (await mcpClient.callTool({
      name: "get_context",
      arguments: {
         search_targets: [
            { target_type: target.targetType, search_text: target.searchText },
         ],
         scopes: [
            {
               environment: ENVIRONMENT_NAME,
               package: PACKAGE_NAME,
               ...(target.source ? { source: target.source } : {}),
               ...(target.entityName ? { entity_name: target.entityName } : {}),
            },
         ],
      },
   })) as {
      content: Array<{ type: string; resource?: { text?: string } }>;
   };
   const text = result.content?.[0]?.resource?.text;
   if (!text) throw new Error("get_context returned no resource text");
   return JSON.parse(text) as GetContextPayload;
}

// This spec's setup is slow enough to need a raised timeout, and it has to
// cover the `beforeAll` hook, not just the tests. `setDefaultTimeout` does
// both, and unlike the suite's `bun test --timeout` flag -- which only exists
// via the `test:integration` script -- it still holds when this file is run on
// its own.
setDefaultTimeout(200_000);

describe.serial("MCP getContext semantic retrieval (E2E Integration)", () => {
   beforeAll(async () => {
      // A local OpenAI-compatible /embeddings endpoint with deterministic
      // vectors. Bound to 127.0.0.1:0; the real port comes from the OS.
      embeddingStub = http.createServer((req, res) => {
         let body = "";
         req.on("data", (chunk) => (body += chunk));
         req.on("end", () => {
            stubRequests++;
            if (stubFailing) {
               res.writeHead(500).end("stub down");
               return;
            }
            const { input } = JSON.parse(body) as { input: string[] };
            stubInputs.push(...input);
            res.writeHead(200, { "Content-Type": "application/json" }).end(
               JSON.stringify({
                  data: input.map((text, index) => ({
                     index,
                     embedding: bigramVector(text),
                  })),
               }),
            );
         });
      });
      await new Promise<void>((resolve) =>
         embeddingStub.listen(0, "127.0.0.1", resolve),
      );
      const port = (embeddingStub.address() as AddressInfo).port;

      env = await setupE2ETestEnvironment({
         env: {
            EMBEDDING_API_KEY: "integration-test-key",
            EMBEDDING_API_BASE: `http://127.0.0.1:${port}/v1`,
            // A stub-distinct model name: the suite shares publisher.db with
            // local manual runs, and rows cached under the real default model
            // name would poison a later real-provider run (the stub's bigram
            // vectors are not text-embedding-3-small's). Under this name the
            // leftovers are inert; a real run's model diff replaces them.
            EMBEDDING_MODEL: "integration-test-bigram-stub",
            EMBEDDING_DIMENSIONS: undefined,
         },
      });
      mcpClient = env.mcpClient;
      // The search index is built once for each loaded package and keeps the
      // embedding provider it was built with, so the package is one this
      // process has never loaded: a copy, in an environment created here.
      sourceDir = fs.mkdtempSync(
         path.join(os.tmpdir(), "semantic-storefront-"),
      );
      fs.cpSync(STOREFRONT, sourceDir, { recursive: true });
      const { environmentStore } = await bootMainServer();
      environmentStore.markInPlace(ENVIRONMENT_NAME);
      await environmentStore.addEnvironment({
         name: ENVIRONMENT_NAME,
         packages: [{ name: PACKAGE_NAME, location: sourceDir }],
         connections: [],
      });
   });

   afterAll(async () => {
      const { environmentStore } = await bootMainServer();
      await environmentStore
         .deleteEnvironment(ENVIRONMENT_NAME)
         .catch(() => undefined);
      if (sourceDir) fs.rmSync(sourceDir, { recursive: true, force: true });
      await cleanupE2ETestEnvironment(env);
      env = null;
      await new Promise<void>((resolve, reject) =>
         embeddingStub.close((err) => (err ? reject(err) : resolve())),
      );
   });

   it(
      "reports indexing while the index builds, then answers semantically, with no scores",
      async () => {
         const first = await callGetContext({
            targetType: "measure",
            searchText: "total sales revenue",
         });
         // A configured server never answers lexically: it is still
         // indexing, or the build already finished.
         expect(["indexing", "semantic"] as (string | undefined)[]).toContain(
            first.retrieval,
         );

         let payload = first;
         for (let i = 0; i < 60 && payload.retrieval !== "semantic"; i++) {
            await new Promise((resolve) => setTimeout(resolve, 500));
            payload = await callGetContext({
               targetType: "measure",
               searchText: "total sales revenue",
            });
         }
         expect(payload.retrieval).toBe("semantic");
         expect(stubRequests).toBeGreaterThan(0);

         const entities = rankedEntities(payload);
         expect(entities.length).toBeGreaterThan(0);
         // No score is sent: the order of sources and entities is the ranking.
         for (const entity of entities) {
            expect(entity.relevance).toBeUndefined();
         }
         // With no model to pick, each cluster sends its best measure under the
         // bigram embedding: percent_of_sales, whose indexed text ("Share of
         // total sales. Computed from total sales (Total revenue)") lands
         // nearer "total sales revenue" than total_sales' own.
         expect(entities[0].name).toBe("percent_of_sales");
         for (const entity of entities) {
            expect(entity.entity_type).toBe("measure");
         }
      },
      { timeout: 60000 },
   );

   it(
      "keeps the semantic index warm across calls (no re-embed per call)",
      async () => {
         const before = stubRequests;
         const payload = await callGetContext({
            targetType: "view",
            searchText: "orders by month",
         });
         expect(payload.retrieval).toBe("semantic");
         // Exactly one stub call: the query embedding. No bulk re-sync.
         expect(stubRequests).toBe(before + 1);
      },
      { timeout: 30000 },
   );

   it(
      "narrows semantic retrieval with a source scope",
      async () => {
         const payload = await callGetContext({
            targetType: "measure",
            searchText: "total sales revenue",
            source: "order_items",
         });
         expect(payload.retrieval).toBe("semantic");
         // A scope names a SOURCE, not a file, and order_items resolves in
         // storefront.malloy and in the files importing it -- so the scope
         // narrows to that source and returns one card per resolving path,
         // the same set the lexical path returns for the same question.
         // Pinned as "every card is order_items, paths distinct" rather than
         // as a count, so adding an importing file does not break this.
         const cards = payload.sources ?? [];
         expect(cards.length).toBeGreaterThan(0);
         const paths = cards.map((c) => c.source_info.resource_id.model_path);
         expect(new Set(paths).size).toBe(paths.length);
         for (const card of cards) {
            expect(card.source_info.resource_id.source).toBe("order_items");
         }
         const entities = rankedEntities(payload);
         // Non-empty, or the per-entity loop below pins nothing.
         expect(entities.length).toBeGreaterThan(0);
         for (const entity of entities) {
            expect(entity.source).toBe("order_items");
         }
      },
      { timeout: 30000 },
   );

   it(
      "narrows semantic retrieval to a pinned entity, with its code",
      async () => {
         const payload = await callGetContext({
            targetType: "measure",
            searchText: "total sales revenue",
            source: "order_items",
            entityName: "total_sales",
         });
         expect(payload.retrieval).toBe("semantic");

         const entities = rankedEntities(payload);
         expect(entities.length).toBeGreaterThan(0);
         // Every row IS the pinned entity. The scan filters on sourceName
         // alone, so before the scope was applied to its output a pinned
         // entity_name narrowed nothing here -- and because pinning also
         // turns include_code on, the caller who asked for one definition
         // got the whole ranked set back with every expression attached.
         for (const entity of entities) {
            expect(entity.name).toBe("total_sales");
         }
         // The other half of the pin: a narrowed call answers with the
         // definition, which is what turning include_code on is for.
         expect(entities.some((entity) => entity.code)).toBe(true);
      },
      { timeout: 30000 },
   );

   it(
      "reuses the stored vectors across a package reload",
      async () => {
         // A reload swaps in a new Package instance, whose index is built
         // again. The stored vectors are keyed by content, so the rebuild finds
         // every one current and embeds only what a question asks about.
         const before = stubInputs.length;
         const reloaded = (await mcpClient.callTool({
            name: "reload_package",
            arguments: {
               environmentName: ENVIRONMENT_NAME,
               packageName: PACKAGE_NAME,
            },
         })) as { isError?: boolean };
         expect(reloaded.isError).toBeFalsy();

         let payload = await callGetContext({
            targetType: "view",
            searchText: "orders by month",
         });
         for (let i = 0; i < 60 && payload.retrieval !== "semantic"; i++) {
            await new Promise((resolve) => setTimeout(resolve, 500));
            payload = await callGetContext({
               targetType: "view",
               searchText: "orders by month",
            });
         }
         expect(payload.retrieval).toBe("semantic");
         // Nothing but the question was sent to the embedding endpoint: the
         // reload recompiled the package and re-embedded none of its text.
         const sent = stubInputs.slice(before);
         expect(sent.length).toBeGreaterThan(0);
         for (const text of sent) expect(text).toContain("orders by month");
      },
      { timeout: 90000 },
   );

   // Keep this test LAST: the induced failure starts the provider
   // cool-down, which short-circuits the semantic path for its window.
   it(
      "returns an error, never lexical results, when the embedding endpoint fails",
      async () => {
         stubFailing = true;
         try {
            const payload = await callGetContext({
               targetType: "view",
               searchText: "top selling products",
            });
            expect(payload.retrieval).toBe("error");
            expect(payload.retrieval_reason).toBe("provider-error");
            expect(rankedEntities(payload)).toEqual([]);
         } finally {
            stubFailing = false;
         }
      },
      { timeout: 30000 },
   );
});
