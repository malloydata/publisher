// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * get_context with the embedding key in a credential file
 * (`retrieval.embedding.credentialFile`), end to end: the real settings
 * resolution, the real provider client and a real HTTP embedding endpoint on
 * loopback, the background index build, and the tool's payload. Pins what the
 * answer says for each state of the file, that a key appearing starts the
 * build for every package waiting on it while each keeps answering, that a
 * key the provider refuses is a provider error, that a rebuild that fails
 * after a key arrives is tried again, and that a rotated key embeds nothing
 * again.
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
import { setRetrievalConfig } from "../config";
import { getPackageEmbeddingStatus } from "../index/package_embedding";
import { _clearCredentialFileCacheForTests } from "../llm/credential_file";
import { _clearEmbeddingProviderForTests } from "../llm/embedding_provider";
import { createEmbeddingModel } from "../llm/registry";
import type { Package } from "../../service/package";
import { compileFcjFixture } from "../../test_helpers/fcj_fixture";
import {
   callPayload,
   embedText,
   semanticHarness,
   type SemanticHarness,
} from "../../test_helpers/get_context_llm_harness";
import { pollFor, pollUntil } from "../../test_helpers/poll";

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
let onChat: (() => void) | undefined;

beforeAll(async () => {
   server = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
         if (req.url?.endsWith("/chat/completions")) {
            chatCalls++;
            onChat?.();
            res.writeHead(500, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: { message: "unavailable" } }));
            return;
         }
         const { input } = JSON.parse(body) as { input: string[] };
         seen.push({
            authorization: req.headers.authorization,
            tags: req.headers["x-example-header"] as string | undefined,
            inputs: input,
         });
         const key = (req.headers.authorization ?? "").replace("Bearer ", "");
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

async function vectorRows(): Promise<number> {
   const rows = await harness.db.all<{ n: number | bigint }>(
      "SELECT count(*) AS n FROM catalog_embeddings WHERE environment_name = 'cred'",
   );
   return Number(rows[0].n);
}

beforeEach(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "credential-search-"));
   file = path.join(dir, "retrieval.json");
   seen.length = 0;
   refused.clear();
   failing.clear();
   chatCalls = 0;
   onChat = undefined;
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

   it("a key appearing starts the build for every loaded package waiting on one", async () => {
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
      expect(harness.registry.awaitingCredential.size).toBe(2);

      writeCredential(live("key-one"));
      // One search, on package A only. It answers from the index it has
      // while the vectors are built.
      const first = await callPayload(handlerA, params("pkg-a"));
      expect(first.isError).toBe(false);
      expect(first.payload.retrieval).toBe("lexical");
      expect(first.payload.retrieval_reason).toBe("vectors-rebuilding");
      expect(first.payload.sources.length).toBeGreaterThan(0);
      // Package B was rebuilt with the key without being asked.
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(b);
            return state?.status === "ready" && state.index.vectors.size > 0;
         }, 10_000),
      ).toBe(true);
      expect(harness.registry.awaitingCredential.size).toBe(0);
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

   it("a rotated key embeds nothing again: the rows and the build's calls are unchanged", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "rotate")).payload.retrieval).toBe(
         "semantic",
      );
      const rows = await vectorRows();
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
      expect(await vectorRows()).toBe(rows);
   });

   it("a key the provider refuses during the build fails the build, as any provider error does", async () => {
      refused.add("deleted-key");
      writeCredential(live("deleted-key"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const built = await untilBuilt(harness.handlerFor(pkg), "refused");
      expect(built.isError).toBe(true);
      expect(built.payload.retrieval).toBe("error");
      expect(built.payload.retrieval_reason).toBe("unavailable");
      expect(harness.registry.awaitingCredential.size).toBe(0);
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

   it("a rebuild that fails after a key arrives keeps the index, answers provider-error, and is tried again", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "retry")).payload.retrieval).toBe(
         "lexical",
      );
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
      expect(waiting.payload.retrieval_reason).toBe("provider-error");
      expect(waiting.payload.sources.length).toBeGreaterThan(0);
      const status = await getPackageEmbeddingStatus(
         harness.registry,
         {} as never,
         "cred",
         "retry",
         pkg,
      );
      expect(status.status).toBe("error");
      expect(status.lastError?.retryAt).toBeDefined();

      // The provider recovers; once the cool-down is over the next search
      // builds again, and the vectors land.
      failing.clear();
      const state = harness.registry.engineStates.get(pkg);
      if (state?.status === "ready") state.rebuildAt = 0;
      await callPayload(handler, params("retry"));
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
      const status = () =>
         getPackageEmbeddingStatus(
            harness.registry,
            {} as never,
            "cred",
            "status",
            pkg,
         );
      // Missing file: an error, as a search answers.
      const missing = await status();
      expect(missing.status).toBe("error");
      expect(missing.lastError?.message).toContain("credentialFile");
      // No key for now: lexical, as a search answers.
      writeCredential({ apiKey: null, reason: "rotating" });
      await untilBuilt(harness.handlerFor(pkg), "status");
      expect((await status()).status).toBe("lexical");
      // A key: the index is built again, then ready.
      writeCredential(live("key-one"));
      expect(["indexing", "ready"]).toContain((await status()).status);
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

   it("an LLM key the provider refuses fails the judge, as any judge error does", async () => {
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
      expect(isError).toBe(true);
      expect(payload.retrieval_stage).toBe("judge");
      expect(payload.judge_model).toBe("failed");
   });

   it("an LLM key that leaves the file mid-build is recorded, and its return builds again", async () => {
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
      const pkg = (await compileFcjFixture()).pkg as Package;
      await untilBuilt(harness.handlerFor(pkg), "llm-lost");
      expect(chatCalls).toBeGreaterThan(0);
      const entry =
         harness.registry.awaitingCredential.get("cred\u0000llm-lost");
      expect(entry?.lacked).toEqual({ embedding: false, llm: true });

      // The key comes back: the next read of the file starts the build.
      onChat = undefined;
      writeLlm({ baseUrl: base, apiKey: "llm-key" });
      await callPayload(harness.handlerFor(pkg), params("llm-lost"));
      expect(harness.registry.awaitingCredential.size).toBe(0);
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
