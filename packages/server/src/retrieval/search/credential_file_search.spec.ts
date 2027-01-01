// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * get_context with the embedding key in a credential file
 * (`retrieval.embedding.credentialFile`), end to end: the real settings
 * resolution, the real provider client and a real HTTP embedding endpoint on
 * loopback, the background index build, and the tool's payload. Pins what the
 * answer says for each state of the file, that a key appearing builds each
 * package again at the next check while it keeps answering
 * (also when the key arrives while a build runs), that a key the provider
 * refuses is a provider error, that a rebuild that fails after a key arrives
 * is tried again, and that a rotated key embeds nothing again.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import fs from "fs";
import http from "http";
import type { AddressInfo } from "net";
import os from "os";
import path from "path";
import { setRetrievalConfig } from "../../settings/retrieval_config";
import { credentialsNow, kickFcjBuild } from "../index/engine_state";
import { getPackageEmbeddingStatus } from "../index/package_embedding";
import { _clearCredentialFileCacheForTests } from "../llm/credential_file";
import { _clearEmbeddingProviderForTests } from "../llm/embedding_provider";
import { createEmbeddingModel } from "../llm/registry";
import type { Package } from "../../service/package/package";
import { DEFAULT_FCJ_SETTINGS } from "../../service/package/package_retrieval_settings";
import { embeddingCredential } from "../llm/embedding_provider";
import { compileFcjFixture } from "../../test_helpers/fcj_fixture";
import { fcjValueFetcher } from "../../test_helpers/fcj_index_fixture";
import {
   callPayload,
   embedText,
   semanticHarness,
   type SemanticHarness,
} from "../../test_helpers/get_context_llm_harness";
import { pollFor, pollUntil } from "../../test_helpers/poll";
import { DEGRADED_WARNING } from "./rerank";

const QUESTION = "number of flights";

interface Seen {
   authorization: string | undefined;
   tags: string | undefined;
   inputs: string[];
}

let server: http.Server;
let base: string;
const seen: Seen[] = [];
/** Keys the endpoint answers 401 for, as a gateway does for a deleted key. */
const refused = new Set<string>();
/** Keys the endpoint answers 400 for, as a provider that is failing would. */
const failing = new Set<string>();
/** Chat requests seen, and what to do at each (a spec's hook). */
let chatCalls = 0;
/** Chat requests answered 401, for a key in `refused`. */
let refusedChats = 0;
let onChat: (() => void) | undefined;
/** What a chat request answers: 500 is retried, 400 is not. */
let chatStatus = 500;
/** When set, a questions prompt gets a valid reply (one question per field). */
let answerQuestions = false;
/** Called at each embedding request, before it is answered (a spec's hook). */
let onEmbed: (() => void) | undefined;

beforeAll(async () => {
   server = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
         const key = (req.headers.authorization ?? "").replace("Bearer ", "");
         if (req.url?.endsWith("/chat/completions")) {
            chatCalls++;
            onChat?.();
            if (
               answerQuestions &&
               !refused.has(key) &&
               body.includes("<fields>")
            ) {
               const count = new Set(
                  [...body.matchAll(/\[(\d+)\] /g)].map((m) => m[1]),
               ).size;
               const results = Array.from({ length: count }, (_, i) => ({
                  index: i + 1,
                  questions: [`what is field ${i + 1}`],
               }));
               res.writeHead(200, { "content-type": "application/json" });
               res.end(
                  JSON.stringify({
                     choices: [
                        { message: { content: JSON.stringify({ results }) } },
                     ],
                     usage: { prompt_tokens: 1, completion_tokens: 1 },
                  }),
               );
               return;
            }
            const status = refused.has(key) ? 401 : chatStatus;
            if (status === 401) refusedChats++;
            res.writeHead(status, { "content-type": "application/json" });
            res.end(
               JSON.stringify({
                  error: {
                     message: status === 401 ? "invalid token" : "unavailable",
                  },
               }),
            );
            return;
         }
         onEmbed?.();
         const { input } = JSON.parse(body) as { input: string[] };
         seen.push({
            authorization: req.headers.authorization,
            tags: req.headers["x-example-header"] as string | undefined,
            inputs: input,
         });
         if (refused.has(key)) {
            res.writeHead(401, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: { message: "invalid token" } }));
            return;
         }
         if (failing.has(key)) {
            res.writeHead(400, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: { message: "bad request" } }));
            return;
         }
         res.writeHead(200, { "content-type": "application/json" });
         res.end(
            JSON.stringify({
               data: input.map((text, index) => ({
                  index,
                  embedding: embedText(text),
               })),
            }),
         );
      });
   });
   await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
   base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`;
});

afterAll(async () => {
   await new Promise((resolve) => server.close(resolve));
});

let dir: string;
let file: string;
let harness: SemanticHarness;

function writeCredential(content: unknown): void {
   const temp = `${file}.tmp`;
   fs.writeFileSync(temp, JSON.stringify(content), { mode: 0o600 });
   fs.renameSync(temp, file);
}

const live = (apiKey: string) => ({
   baseUrl: base,
   apiKey,
   headers: { "x-example-header": "example-value" },
});

/** A package that searches without the judge, so a failing chat stub does not fail its search. */
const noJudge = { prompts: {}, fcj: { ...DEFAULT_FCJ_SETTINGS, judge: false } };

const params = (pkg: string) => ({
   search_targets: [{ target_type: "measure", search_text: QUESTION }],
   scopes: [{ environment: "cred", package: pkg }],
});

/** Ask until the background build lands: any answer but `indexing`. */
function untilBuilt(
   handler: ReturnType<SemanticHarness["handlerFor"]>,
   pkg: string,
) {
   return pollFor(
      () => callPayload(handler, params(pkg)),
      (out) => out.payload.retrieval !== "indexing",
      10_000,
   );
}

/**
 * What GET …/embedding-index answers after the check for due builds of a package nobody searched.
 * `served` is the package the environment serves under the name; `pkg` by
 * default, another for a pinned version read.
 */
function indexStatus(pkg: Package, packageName: string, served: unknown = pkg) {
   const environment = {
      getPackage: async () => pkg,
      peekPackage: () => served,
      getStaleCompileErrors: () => new Map(),
      listApiConnections: () => [],
   };
   const store = {
      getEnvironment: async () => environment,
      peekEnvironment: () => environment,
      listEnvironments: async () => [],
   } as never;
   if (served === pkg) {
      kickFcjBuild({
         registry: harness.registry,
         environmentStore: store,
         catalog: harness.catalog,
         environmentName: "cred",
         packageName,
         pkg,
      });
   }
   return getPackageEmbeddingStatus(
      harness.registry,
      store,
      "cred",
      packageName,
      pkg,
   );
}

/** The package's state once it is ready with vectors, else undefined. */
function readyWithVectors(pkg: Package) {
   const state = harness.registry.engineStates.get(pkg);
   return state?.status === "ready" && state.index.vectors.size > 0
      ? state
      : undefined;
}

async function vectorRows(packageName: string): Promise<number> {
   const owner = { environmentName: "cred", packageName };
   return (await harness.derived.rows(owner, "vector")).length;
}

beforeEach(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "credential-search-"));
   file = path.join(dir, "retrieval.json");
   seen.length = 0;
   refused.clear();
   failing.clear();
   chatCalls = 0;
   refusedChats = 0;
   onChat = undefined;
   onEmbed = undefined;
   chatStatus = 500;
   answerQuestions = false;
   _clearCredentialFileCacheForTests();
   _clearEmbeddingProviderForTests();
   setRetrievalConfig({
      embedding: { credentialFile: file, queryPrefix: "", documentPrefix: "" },
      dimensionValues: { enabled: false },
   });
   harness = await semanticHarness();
   // The harness's own stub provider is not installed: the provider is the
   // one the settings build, over the file.
   _clearEmbeddingProviderForTests();
});

afterEach(async () => {
   harness.registry.valueFetcherOverride = undefined;
   await harness.close();
   _clearEmbeddingProviderForTests();
   setRetrievalConfig(undefined);
   _clearCredentialFileCacheForTests();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("get_context with the embedding key in a credential file", () => {
   it("a missing file answers error, no-credential", async () => {
      const { pkg } = await compileFcjFixture();
      const { isError, payload } = await callPayload(
         harness.handlerFor(pkg),
         params("missing"),
      );
      expect(isError).toBe(true);
      expect(payload.retrieval).toBe("error");
      expect(payload.retrieval_reason).toBe("no-credential");
      expect(payload.judge_model).toBe("off");
      expect(seen).toHaveLength(0);
   });

   it("a file that is not JSON answers error, no-credential, and never quotes it", async () => {
      fs.writeFileSync(file, '{ "apiKey": "sk-not-json-1234"');
      const { pkg } = await compileFcjFixture();
      const result = await harness.handlerFor(pkg)(params("not-json"));
      const text = JSON.stringify(result);
      expect(result.isError).toBe(true);
      expect(text).toContain("no-credential");
      expect(text).not.toContain("sk-not-json-1234");
   });

   it('"apiKey": null with a reason answers lexical, credential-withheld, with the reason in a warning, and embeds nothing', async () => {
      writeCredential({ apiKey: null, reason: "indexing" });
      const { pkg } = await compileFcjFixture();
      const { isError, payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "withheld",
      );
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("lexical");
      // The file's words never become a reason code, even one the server uses.
      expect(payload.retrieval_reason).toBe("credential-withheld");
      expect(payload.warnings).toContain(
         "The embedding credential file holds no key for now, so this search matched by keyword and stored value only. The file says: indexing",
      );
      expect(payload.retrieval_model).toBe("text-embedding-3-small");
      expect(payload.sources.length).toBeGreaterThan(0);
      expect(seen).toHaveLength(0);
   });

   it("a key appearing builds each package again at the next check, while it keeps answering", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const a = (await compileFcjFixture()).pkg as Package;
      const b = (await compileFcjFixture()).pkg as Package;
      const handlerA = harness.handlerFor(a);
      const handlerB = harness.handlerFor(b);
      expect((await untilBuilt(handlerA, "pkg-a")).payload.retrieval).toBe(
         "lexical",
      );
      expect((await untilBuilt(handlerB, "pkg-b")).payload.retrieval).toBe(
         "lexical",
      );
      for (const pkg of [a, b]) {
         const state = harness.registry.engineStates.get(pkg);
         expect(state?.status === "ready" && state.lacked).toEqual({
            embedding: true,
            llm: false,
         });
      }

      writeCredential(live("key-one"));
      // A search on package A answers from the index it has while the
      // vectors are built.
      const first = await callPayload(handlerA, params("pkg-a"));
      expect(first.isError).toBe(false);
      expect(first.payload.retrieval).toBe("lexical");
      expect(first.payload.retrieval_reason).toBe("vectors-rebuilding");
      expect(first.payload.sources.length).toBeGreaterThan(0);
      // A status read on package B starts its rebuild, as a search would.
      expect((await indexStatus(b, "pkg-b")).status).toBe("indexing");
      expect(
         await pollUntil(
            () => !!readyWithVectors(a) && !!readyWithVectors(b),
            10_000,
         ),
      ).toBe(true);
      expect(readyWithVectors(a)?.lacked).toBeUndefined();
      const answerA = await untilBuilt(handlerA, "pkg-a");
      expect(answerA.payload.retrieval).toBe("semantic");
      expect(answerA.payload.retrieval_reason).toBeUndefined();
      expect(answerA.payload.retrieval_model).toBe("text-embedding-3-small@64");
      expect(
         (await callPayload(handlerB, params("pkg-b"))).payload.retrieval,
      ).toBe("semantic");
      // Every request carried the file's key and headers.
      expect(seen.length).toBeGreaterThan(0);
      expect(new Set(seen.map((s) => s.authorization))).toEqual(
         new Set(["Bearer key-one"]),
      );
      expect(new Set(seen.map((s) => s.tags))).toEqual(
         new Set(["example-value"]),
      );
   });

   it("a key that arrives and is read while the build runs is used once the build lands", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "llm-key" }),
      );
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      // Index-time chat calls fail at once, unretried.
      chatStatus = 400;
      // The first index-time chat call, before the vectors step: the key
      // arrives and is read, while the build still runs without it.
      onChat = () => {
         onChat = undefined;
         writeCredential(live("key-one"));
         expect(embeddingCredential()?.state).toBe("live");
      };
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const handler = harness.handlerFor(pkg);
      await untilBuilt(handler, "mid-build");
      expect(chatCalls).toBeGreaterThan(0);
      // The build lands without vectors; the next search sees the key.
      expect(
         await pollUntil(async () => {
            await callPayload(handler, params("mid-build"));
            return !!readyWithVectors(pkg);
         }, 10_000),
      ).toBe(true);
      expect(
         (await callPayload(handler, params("mid-build"))).payload.retrieval,
      ).toBe("semantic");
   });

   it("an embedding key withheld partway through a first build answers lexical, credential-withheld, not an error", async () => {
      writeCredential(live("key-one"));
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "llm-key" }),
      );
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      chatStatus = 400;
      // Before the vectors step, which then finds no key.
      onChat = () => {
         onChat = undefined;
         writeCredential({ apiKey: null, reason: "rotating" });
      };
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const { isError, payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "lost-first",
      );
      expect(chatCalls).toBeGreaterThan(0);
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("lexical");
      expect(payload.retrieval_reason).toBe("credential-withheld");
      const state = harness.registry.engineStates.get(pkg);
      expect(state?.status === "ready" && state.lacked?.embedding).toBe(true);
   });

   it("a first build that loses the embedding key and builds again spends one maxCallsPerSync, not two", async () => {
      writeCredential(live("key-one"));
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "llm-key" }),
      );
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 2,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      // Each chat call fails at once, unretried, so each is one request.
      chatStatus = 400;
      // The first call takes the embedding key, so the vectors step fails
      // and the build runs again without it.
      onChat = () => {
         onChat = undefined;
         writeCredential({ apiKey: null, reason: "rotating" });
      };
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const { payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "lost-first-budget",
      );
      expect(payload.retrieval_reason).toBe("credential-withheld");
      // Both attempts together stay inside the one limit.
      expect(chatCalls).toBe(2);
   });

   it("a key withheld during a rebuild starts no cool-down, and its return starts the rebuild", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "llm-key" }),
      );
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      chatStatus = 400;
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect(
         (await untilBuilt(handler, "rebuild-lost")).payload.retrieval,
      ).toBe("lexical");
      // The key arrives; the rebuild's first chat call, before its vectors
      // step, finds the key withheld again.
      onChat = () => {
         onChat = undefined;
         writeCredential({ apiKey: null, reason: "rotating" });
      };
      writeCredential(live("key-one"));
      await callPayload(handler, params("rebuild-lost"));
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(pkg);
            return state?.status === "ready" && !state.rebuilding;
         }, 10_000),
      ).toBe(true);
      const state = harness.registry.engineStates.get(pkg);
      expect(state?.status === "ready" && state.rebuildError).toBeUndefined();
      expect(state?.status === "ready" && state.rebuildAt).toBeUndefined();
      expect(state?.status === "ready" && state.lacked?.embedding).toBe(true);
      // The key is back: the next check starts the rebuild at once.
      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("rebuild-lost"))).payload
            .retrieval_reason,
      ).toBe("vectors-rebuilding");
      expect(await pollUntil(() => !!readyWithVectors(pkg), 10_000)).toBe(true);
   });

   it("a key lost while the stored values are embedded is recorded, so its return builds again", async () => {
      writeCredential(live("key-one"));
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         dimensionValues: { enabled: true },
      });
      harness.registry.valueFetcherOverride = fcjValueFetcher;
      // The entity vectors' request goes out with the key; the values'
      // vectors, the next embedding call, find none.
      onEmbed = () => {
         onEmbed = undefined;
         writeCredential({ apiKey: null, reason: "rotating" });
      };
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      await untilBuilt(harness.handlerFor(pkg), "values-lost");
      const state = harness.registry.engineStates.get(pkg);
      expect(state?.status).toBe("ready");
      if (state?.status !== "ready") return;
      expect(state.index.vectors.size).toBeGreaterThan(0);
      expect(state.index.report.valueVectors.failure).toContain("holds no key");
      expect(state.lacked).toEqual({ embedding: true, llm: false });
   });

   it("the status reports a first build that is still running as indexing, while the key is withheld", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      // Hold the build queue so the first build stays queued.
      let release: () => void = () => undefined;
      void harness.registry.embeddingSyncQueue.enqueue(
         () => new Promise<void>((resolve) => (release = resolve)),
      );
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      const search = await callPayload(handler, params("queued"));
      expect(search.payload.retrieval).toBe("indexing");
      expect((await indexStatus(pkg, "queued")).status).toBe("indexing");
      release();
      expect((await untilBuilt(handler, "queued")).payload.retrieval).toBe(
         "lexical",
      );
      expect((await indexStatus(pkg, "queued")).status).toBe("lexical");
   });

   it("a status read of a version nobody serves starts no rebuild and keeps its state", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      await untilBuilt(harness.handlerFor(pkg), "pinned");
      const before = harness.registry.engineStates.get(pkg);
      expect(before?.status === "ready" && before.lacked?.embedding).toBe(true);
      writeCredential(live("key-one"));
      // Another package is served under the name: this one is a pinned version.
      await indexStatus(pkg, "pinned", { other: true });
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect(harness.registry.engineStates.get(pkg)).toBe(before);
   });

   it("a key lost during a retry after a failed rebuild leaves nothing due until the key is back", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "llm-key" }),
      );
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      chatStatus = 400;
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const handler = harness.handlerFor(pkg);
      await untilBuilt(handler, "retry-lost");
      // A rebuild with the key fails on the provider.
      failing.add("key-one");
      writeCredential(live("key-one"));
      await callPayload(handler, params("retry-lost"));
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(pkg);
            return (
               state?.status === "ready" && state.rebuildError !== undefined
            );
         }, 10_000),
      ).toBe(true);
      // The cool-down ends; the retry loses the key before its vectors.
      failing.clear();
      const failed = harness.registry.engineStates.get(pkg);
      if (failed?.status === "ready") failed.rebuildAt = 0;
      onChat = () => {
         onChat = undefined;
         writeCredential({ apiKey: null, reason: "rotating" });
      };
      await callPayload(handler, params("retry-lost"));
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(pkg);
            return state?.status === "ready" && !state.rebuilding;
         }, 10_000),
      ).toBe(true);
      const restored = harness.registry.engineStates.get(pkg);
      expect(
         restored?.status === "ready" && restored.rebuildAt,
      ).toBeUndefined();
      expect(
         restored?.status === "ready" && restored.rebuildError,
      ).toBeUndefined();
      // Key still withheld: a search starts nothing.
      const calls = chatCalls;
      await callPayload(handler, params("retry-lost"));
      expect(harness.registry.engineStates.get(pkg)).toBe(restored);
      expect(chatCalls).toBe(calls);
   });

   it("an index with vectors is not rebuilt while the key is withheld, even when a rebuild is due", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect(
         (await untilBuilt(handler, "keep-vectors")).payload.retrieval,
      ).toBe("semantic");
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status !== "ready") throw new Error("not ready");
      // A rebuild for unread values falls due while the key is withheld.
      state.rebuildAt = 0;
      writeCredential({ apiKey: null, reason: "rotating" });
      await callPayload(handler, params("keep-vectors"));
      expect(harness.registry.engineStates.get(pkg)).toBe(state);
      expect(state.rebuilding).toBeUndefined();
      // The key is back: the vectors answer at once, and the due rebuild runs.
      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("keep-vectors"))).payload.retrieval,
      ).toBe("semantic");
      expect(
         await pollUntil(() => {
            const now = harness.registry.engineStates.get(pkg);
            return (
               now?.status === "ready" &&
               now.index !== state.index &&
               now.index.vectors.size > 0
            );
         }, 10_000),
      ).toBe(true);
   });

   it("the check starts no rebuild for unread values of a package nobody searched, only for a key that arrived", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      await untilBuilt(harness.handlerFor(pkg), "status-values");
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status !== "ready") throw new Error("not ready");
      state.rebuildAt = 0;
      harness.registry.searched.delete(pkg);
      await indexStatus(pkg, "status-values");
      expect(harness.registry.engineStates.get(pkg)).toBe(state);
      expect(state.rebuilding).toBeUndefined();
   });

   it("with the key withheld, the status of a failed first build is its error, as a search says", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      harness.registry.engineStates.set(pkg, {
         status: "error",
         message: "the build failed",
         failedAt: Date.now(),
         failedWith: credentialsNow(harness.registry),
      });
      const search = await callPayload(
         harness.handlerFor(pkg),
         params("failed-first"),
      );
      expect(search.payload.retrieval).toBe("error");
      expect((await indexStatus(pkg, "failed-first")).status).toBe("error");
   });

   it("a key that arrives after a rebuild that failed without it starts the rebuild at once", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      await untilBuilt(handler, "failed-without");
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status !== "ready") throw new Error("not ready");
      // A rebuild for unread values failed while the key was withheld.
      state.rebuildError = "a value read timed out";
      state.rebuildAt = Date.now() + 60_000;
      state.failedWith = credentialsNow(harness.registry);
      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("failed-without"))).payload
            .retrieval_reason,
      ).toBe("vectors-rebuilding");
      expect(await pollUntil(() => !!readyWithVectors(pkg), 10_000)).toBe(true);
      expect(
         (await callPayload(handler, params("failed-without"))).payload
            .retrieval,
      ).toBe("semantic");
   });

   it("a rebuild queued before the key is withheld keeps the vectors", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "queued-lost")).payload.retrieval).toBe(
         "semantic",
      );
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status !== "ready") throw new Error("not ready");
      // A rebuild for unread values is due, and waits in the queue.
      state.rebuildAt = 0;
      let release: () => void = () => undefined;
      void harness.registry.embeddingSyncQueue.enqueue(
         () => new Promise<void>((resolve) => (release = resolve)),
      );
      await callPayload(handler, params("queued-lost"));
      const queued = harness.registry.engineStates.get(pkg);
      expect(queued?.status === "ready" && queued.rebuilding).toBe(true);
      // The key goes before the rebuild starts.
      writeCredential({ apiKey: null, reason: "rotating" });
      release();
      expect(
         await pollUntil(() => {
            const now = harness.registry.engineStates.get(pkg);
            return now?.status === "ready" && !now.rebuilding;
         }, 10_000),
      ).toBe(true);
      const kept = harness.registry.engineStates.get(pkg);
      expect(kept?.status === "ready" && kept.index).toBe(state.index);
      // The key is back: the vectors answer at once.
      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("queued-lost"))).payload.retrieval,
      ).toBe("semantic");
   });

   it("a rebuild while the LLM file has no key keeps the stored questions", async () => {
      writeCredential(live("key-one"));
      const llmFile = path.join(dir, "llm.json");
      const writeLlm = (content: unknown) => {
         fs.writeFileSync(`${llmFile}.tmp`, JSON.stringify(content));
         fs.renameSync(`${llmFile}.tmp`, llmFile);
      };
      writeLlm({ baseUrl: base, apiKey: "llm-key" });
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      chatStatus = 400;
      answerQuestions = true;
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const handler = harness.handlerFor(pkg);
      await untilBuilt(handler, "keep-questions");
      const first = harness.registry.engineStates.get(pkg);
      if (first?.status !== "ready") throw new Error("not ready");
      expect(first.index.report.questions.written).toBeGreaterThan(0);
      // The LLM key goes; a rebuild for unread values runs meanwhile.
      writeLlm({ apiKey: null, reason: "rotating" });
      first.rebuildAt = 0;
      const calls = chatCalls;
      await callPayload(handler, params("keep-questions"));
      expect(
         await pollUntil(() => {
            const now = harness.registry.engineStates.get(pkg);
            return now?.status === "ready" && now.index !== first.index;
         }, 10_000),
      ).toBe(true);
      const rebuilt = harness.registry.engineStates.get(pkg);
      if (rebuilt?.status !== "ready") throw new Error("not ready");
      expect(rebuilt.index.report.questions.reused).toBe(
         first.index.report.questions.written,
      );
      expect(rebuilt.index.questions.size).toBe(first.index.questions.size);
      expect(rebuilt.lacked).toEqual({ embedding: false, llm: true });
      expect(chatCalls).toBe(calls);
   });

   it("a rotated key embeds nothing again: the rows and the build's calls are unchanged", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "rotate")).payload.retrieval).toBe(
         "semantic",
      );
      const rows = await vectorRows("rotate");
      expect(rows).toBeGreaterThan(0);

      writeCredential(live("key-two"));
      seen.length = 0;
      const after = await callPayload(handler, params("rotate"));
      expect(after.payload.retrieval).toBe("semantic");
      // The next call used the new key, for the question alone.
      expect(seen).toEqual([
         {
            authorization: "Bearer key-two",
            tags: "example-value",
            inputs: [QUESTION],
         },
      ]);

      // A fresh build under the new key reuses every stored vector.
      seen.length = 0;
      harness.registry.engineStates.delete(pkg);
      expect((await untilBuilt(handler, "rotate")).payload.retrieval).toBe(
         "semantic",
      );
      expect(
         seen.every((s) => s.inputs.length === 1 && s.inputs[0] === QUESTION),
      ).toBe(true);
      expect(await vectorRows("rotate")).toBe(rows);
   });

   it("a key the provider refuses during the build fails the build, as any provider error does", async () => {
      refused.add("deleted-key");
      writeCredential(live("deleted-key"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const built = await untilBuilt(harness.handlerFor(pkg), "refused");
      expect(built.isError).toBe(true);
      expect(built.payload.retrieval).toBe("error");
      expect(built.payload.retrieval_reason).toBe("unavailable");
   });

   it("after a build the provider refused, a replaced file is built with at the next check, inside the cool-down", async () => {
      refused.add("bad-key");
      writeCredential(live("bad-key"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect(
         (await untilBuilt(handler, "replaced")).payload.retrieval_reason,
      ).toBe("unavailable");

      // The same key, written again: a new file, no new build.
      const failed = harness.registry.engineStates.get(pkg);
      seen.length = 0;
      writeCredential(live("bad-key"));
      for (let i = 0; i < 3; i++)
         await callPayload(handler, params("replaced"));
      expect(harness.registry.engineStates.get(pkg)).toBe(failed);
      expect(seen).toHaveLength(0);

      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("replaced"))).payload.retrieval,
      ).toBe("indexing");
      expect((await untilBuilt(handler, "replaced")).payload.retrieval).toBe(
         "semantic",
      );
      expect(new Set(seen.map((s) => s.authorization))).toEqual(
         new Set(["Bearer key-one"]),
      );
   });

   it("after a rebuild the provider refused, a replaced file is built with at the next check, inside the cool-down", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      await untilBuilt(handler, "replaced-rebuild");
      refused.add("bad-key");
      writeCredential(live("bad-key"));
      await callPayload(handler, params("replaced-rebuild"));
      const waiting = () => {
         const state = harness.registry.engineStates.get(pkg);
         return state?.status === "ready" && state.rebuildError !== undefined;
      };
      expect(await pollUntil(waiting, 10_000)).toBe(true);

      // The same key, written again, waits.
      seen.length = 0;
      writeCredential(live("bad-key"));
      expect(
         (await callPayload(handler, params("replaced-rebuild"))).payload
            .retrieval_reason,
      ).toBe("vectors-rebuild-failed");
      expect(seen).toHaveLength(0);

      writeCredential(live("key-one"));
      expect(
         (await callPayload(handler, params("replaced-rebuild"))).payload
            .retrieval_reason,
      ).toBe("vectors-rebuilding");
      expect(await pollUntil(() => !!readyWithVectors(pkg), 10_000)).toBe(true);
      expect(
         (await callPayload(handler, params("replaced-rebuild"))).payload
            .retrieval,
      ).toBe("semantic");
   });

   it("a key the provider refuses after the build answers error, provider-error", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "deleted")).payload.retrieval).toBe(
         "semantic",
      );
      refused.add("key-one");
      const { isError, payload } = await callPayload(
         handler,
         params("deleted"),
      );
      expect(isError).toBe(true);
      expect(payload.retrieval).toBe("error");
      expect(payload.retrieval_reason).toBe("provider-error");
   });

   it("a rebuild that fails after a key arrives keeps the index, answers vectors-rebuild-failed, and is tried again", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "retry")).payload.retrieval).toBe(
         "lexical",
      );
      // Two builds in a row left values unread before this.
      const lexical = harness.registry.engineStates.get(pkg);
      if (lexical?.status === "ready") lexical.valueFailures = 2;
      failing.add("key-one");
      writeCredential(live("key-one"));
      await callPayload(handler, params("retry"));
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(pkg);
            return state?.status === "ready" && state.rebuildAt !== undefined;
         }, 10_000),
      ).toBe(true);
      const waiting = await callPayload(handler, params("retry"));
      expect(waiting.isError).toBe(false);
      expect(waiting.payload.retrieval).toBe("lexical");
      expect(waiting.payload.retrieval_reason).toBe("vectors-rebuild-failed");
      expect(waiting.payload.sources.length).toBeGreaterThan(0);
      // The status says what the search does: lexical, until the retry.
      const status = await indexStatus(pkg, "retry");
      expect(status.status).toBe("lexical");
      expect(status.reason).toBe("cooldown");
      expect(status.lastError?.retryAt).toBeDefined();
      // The first failed rebuild waits a minute, whatever unread values
      // came before it.
      const failed = harness.registry.engineStates.get(pkg);
      if (failed?.status !== "ready") throw new Error("not ready");
      expect(failed.rebuildFailures).toBe(1);
      expect(failed.valueFailures).toBe(2);
      expect((failed.rebuildAt ?? 0) - Date.now()).toBeLessThanOrEqual(60_000);

      // The provider recovers; once the cool-down is over the next search
      // builds again, and the vectors land.
      failing.clear();
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status === "ready") state.rebuildAt = 0;
      // The search that starts the retry says so.
      expect(
         (await callPayload(handler, params("retry"))).payload.retrieval_reason,
      ).toBe("vectors-rebuilding");
      expect(
         await pollUntil(() => {
            const now = harness.registry.engineStates.get(pkg);
            return now?.status === "ready" && now.index.vectors.size > 0;
         }, 10_000),
      ).toBe(true);
      expect(
         (await callPayload(handler, params("retry"))).payload.retrieval,
      ).toBe("semantic");
   });

   it("the embedding-index status says what a search would do", async () => {
      const pkg = (await compileFcjFixture()).pkg as Package;
      const status = () => indexStatus(pkg, "status");
      // Missing file: an error, as a search answers.
      const missing = await status();
      expect(missing.status).toBe("error");
      expect(missing.lastError?.message).toContain("credentialFile");
      // No key for now: lexical, as a search answers, with a reason that
      // tells it from a server with no embedding provider.
      writeCredential({ apiKey: null, reason: "rotating" });
      await untilBuilt(harness.handlerFor(pkg), "status");
      const withheld = await status();
      expect(withheld.status).toBe("lexical");
      expect(withheld.reason).toBe("credential-withheld");
      // A key: the read starts the rebuild, then the index is ready.
      writeCredential(live("key-one"));
      expect((await status()).status).toBe("indexing");
      expect(
         await pollUntil(
            async () => (await status()).status === "ready",
            10_000,
         ),
      ).toBe(true);
   });

   it("a refused key's error names the credential file, not the key variable", async () => {
      refused.add("deleted-key");
      writeCredential(live("deleted-key"));
      const model = createEmbeddingModel({
         // The file's baseUrl wins over this provider's own.
         provider: "openai",
         model: "text-embedding-3-small",
         credentialFile: file,
         queryPrefix: "",
         documentPrefix: "",
      } as Parameters<typeof createEmbeddingModel>[0]);
      const error = await model.embedBatch(["x"], 5_000).catch((e) => e);
      expect(String(error.message)).toContain(
         "authentication failed; check the key in the file named by retrieval.embedding.credentialFile",
      );
      expect(String(error.message)).not.toContain("API_KEY");
      expect(error.status).toBe(401);
   });

   it("an LLM key the provider refuses is a judge failure, as any judge error is", async () => {
      const llmFile = path.join(dir, "llm.json");
      fs.writeFileSync(
         llmFile,
         JSON.stringify({ baseUrl: base, apiKey: "deleted-llm-key" }),
      );
      refused.add("deleted-llm-key");
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "judge-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 0,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const { isError, payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "judge-refused",
      );
      // A judge that fails leaves search's order, never an error, and says
      // it failed: the key is not treated as missing.
      expect(isError).toBe(false);
      expect(payload.ranking).toBe("search");
      expect(payload.judge_model).toBe("failed");
      expect(payload.warnings).toContain(DEGRADED_WARNING);
      // The endpoint did refuse the key: a 401, not some other failure.
      expect(refusedChats).toBeGreaterThan(0);
   });

   for (const judge of ["auto", false] as const) {
      it(`an LLM key that leaves the file mid-build is recorded, and its return builds again (judge: ${judge})`, async () => {
         const llmFile = path.join(dir, "llm.json");
         const writeLlm = (content: unknown) => {
            fs.writeFileSync(`${llmFile}.tmp`, JSON.stringify(content));
            fs.renameSync(`${llmFile}.tmp`, llmFile);
         };
         writeLlm({ baseUrl: base, apiKey: "llm-key" });
         // The first index-time chat call finds the key gone for the rest.
         onChat = () => writeLlm({ apiKey: null, reason: "rotating" });
         setRetrievalConfig({
            embedding: {
               credentialFile: file,
               queryPrefix: "",
               documentPrefix: "",
            },
            llm: {
               provider: "openai-compatible",
               model: "index-model",
               baseUrl: base,
               credentialFile: llmFile,
               timeoutMs: 5_000,
               concurrency: 1,
               maxCallsPerSync: 1_000,
               maxCallsPerRequest: 10,
            },
            dimensionValues: { enabled: false },
         });
         writeCredential(live("key-one"));
         const pkg = (
            await compileFcjFixture(undefined, undefined, {
               prompts: {},
               fcj: { ...DEFAULT_FCJ_SETTINGS, judge },
            })
         ).pkg as Package;
         const handler = harness.handlerFor(pkg);
         await untilBuilt(handler, "llm-lost");
         expect(chatCalls).toBeGreaterThan(0);
         const lost = harness.registry.engineStates.get(pkg);
         expect(lost?.status === "ready" && lost.lacked).toEqual({
            embedding: false,
            llm: true,
         });

         // The key comes back: the next search, which with the judge off
         // reads the LLM file only to check this, builds again.
         onChat = undefined;
         // The rebuild's chat calls fail at once, unretried; failing is not
         // lacking, so it lands with nothing recorded.
         chatStatus = 400;
         writeLlm({ baseUrl: base, apiKey: "llm-key" });
         await callPayload(handler, params("llm-lost"));
         expect(
            await pollUntil(() => {
               const state = harness.registry.engineStates.get(pkg);
               return (
                  state?.status === "ready" &&
                  !state.rebuilding &&
                  state.lacked === undefined
               );
            }, 10_000),
         ).toBe(true);
      });
   }

   it("an LLM key that arrives while the embedding file has no key starts the rebuild", async () => {
      const llmFile = path.join(dir, "llm.json");
      const writeLlm = (content: unknown) => {
         fs.writeFileSync(`${llmFile}.tmp`, JSON.stringify(content));
         fs.renameSync(`${llmFile}.tmp`, llmFile);
      };
      writeLlm({ apiKey: null, reason: "rotating" });
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "index-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 1_000,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      // No reason: no embedding key at all, so every search is an error.
      writeCredential({ apiKey: null });
      // Index-time chat calls fail at once, unretried.
      chatStatus = 400;
      const pkg = (await compileFcjFixture(undefined, undefined, noJudge))
         .pkg as Package;
      const handler = harness.handlerFor(pkg);
      const stateIs = (lacked: { embedding: boolean; llm: boolean }) => () => {
         const state = harness.registry.engineStates.get(pkg);
         return (
            state?.status === "ready" &&
            !state.rebuilding &&
            JSON.stringify(state.lacked) === JSON.stringify(lacked)
         );
      };
      // The search is an error, but it still builds the index, lacking both keys.
      const first = await callPayload(handler, params("llm-arrives"));
      expect(first.payload.retrieval_reason).toBe("no-credential");
      expect(
         await pollUntil(stateIs({ embedding: true, llm: true }), 10_000),
      ).toBe(true);
      expect(chatCalls).toBe(0);

      // The LLM key arrives. The next search is still a no-credential
      // error, and it rebuilds the index with the LLM key.
      writeLlm({ baseUrl: base, apiKey: "llm-key" });
      const next = await callPayload(handler, params("llm-arrives"));
      expect(next.payload.retrieval_reason).toBe("no-credential");
      expect(
         await pollUntil(stateIs({ embedding: true, llm: false }), 10_000),
      ).toBe(true);
      expect(chatCalls).toBeGreaterThan(0);
   });

   it("an LLM key that leaves the file mid-judge answers unjudged, not an error", async () => {
      const llmFile = path.join(dir, "llm.json");
      const writeLlm = (content: unknown) => {
         fs.writeFileSync(`${llmFile}.tmp`, JSON.stringify(content));
         fs.renameSync(`${llmFile}.tmp`, llmFile);
      };
      writeLlm({ baseUrl: base, apiKey: "llm-key" });
      setRetrievalConfig({
         embedding: {
            credentialFile: file,
            queryPrefix: "",
            documentPrefix: "",
         },
         llm: {
            provider: "openai-compatible",
            model: "judge-model",
            baseUrl: base,
            credentialFile: llmFile,
            timeoutMs: 5_000,
            concurrency: 1,
            maxCallsPerSync: 0,
            maxCallsPerRequest: 10,
         },
         dimensionValues: { enabled: false },
      });
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      // The judge's first call fails (a 500) and takes the key with it, so
      // its retry finds no key in the file. Index-time steps make no chat
      // call here (maxCallsPerSync: 0), so the first is the judge's.
      onChat = () => {
         onChat = undefined;
         writeLlm({ apiKey: null, reason: "rotating" });
      };
      const { isError, payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "judge-lost",
      );
      expect(chatCalls).toBeGreaterThan(0);
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("semantic");
      expect(payload.judge_model).toBe("off");
      expect(payload.warnings).toContain(
         "The LLM credential file lost its key during this search, so it was answered without the judge.",
      );
   });

   it("a key withdrawn after the build answers lexical with the reason, from the same index", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "withdrawn")).payload.retrieval).toBe(
         "semantic",
      );
      writeCredential({ apiKey: null, reason: "maintenance" });
      seen.length = 0;
      const { payload } = await callPayload(handler, params("withdrawn"));
      expect(payload.retrieval).toBe("lexical");
      expect(payload.retrieval_reason).toBe("credential-withheld");
      expect(JSON.stringify(payload.warnings)).toContain("maintenance");
      expect(seen).toHaveLength(0);
      fs.rmSync(file);
      const gone = await callPayload(handler, params("withdrawn"));
      expect(gone.isError).toBe(true);
      expect(gone.payload.retrieval_reason).toBe("no-credential");
   });
});
