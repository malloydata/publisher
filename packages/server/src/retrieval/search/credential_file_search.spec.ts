// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * get_context with the embedding key in a credential file
 * (`retrieval.embedding.credentialFile`), end to end: the real settings
 * resolution, the real provider client and a real HTTP embedding endpoint on
 * loopback, the background index build, and the tool's payload. Pins what the
 * answer says for each state of the file, that a key appearing starts the
 * build for every package waiting on it while each keeps answering, that a
 * key the provider refuses answers lexically, and that a rotated key embeds
 * nothing again.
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

beforeAll(async () => {
   server = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
         const { input } = JSON.parse(body) as { input: string[] };
         seen.push({
            authorization: req.headers.authorization,
            tags: req.headers["x-example-tags"] as string | undefined,
            inputs: input,
         });
         const key = (req.headers.authorization ?? "").replace("Bearer ", "");
         if (refused.has(key)) {
            res.writeHead(401, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: { message: "invalid token" } }));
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
   headers: { "x-example-tags": "a:b,c:d" },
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

   it('"apiKey": null with a reason answers lexical with that reason, and embeds nothing', async () => {
      writeCredential({ apiKey: null, reason: "turn-ended" });
      const { pkg } = await compileFcjFixture();
      const { isError, payload } = await untilBuilt(
         harness.handlerFor(pkg),
         "withheld",
      );
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("lexical");
      expect(payload.retrieval_reason).toBe("turn-ended");
      expect(payload.retrieval_model).toBe("text-embedding-3-small");
      expect(payload.sources.length).toBeGreaterThan(0);
      expect(seen).toHaveLength(0);
   });

   it("a key appearing starts the build for every loaded package waiting on one", async () => {
      writeCredential({ apiKey: null, reason: "turn-ended" });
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
      expect(first.payload.retrieval_reason).toBe("indexing");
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
      expect(new Set(seen.map((s) => s.tags))).toEqual(new Set(["a:b,c:d"]));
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
            tags: "a:b,c:d",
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

   it("a key the provider refuses during the build answers lexical, and a new key in the file builds the vectors", async () => {
      refused.add("deleted-key");
      writeCredential(live("deleted-key"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      const built = await untilBuilt(handler, "refused");
      expect(built.isError).toBe(false);
      expect(built.payload.retrieval).toBe("lexical");
      expect(built.payload.retrieval_reason).toBe("key-refused");
      expect(built.payload.sources.length).toBeGreaterThan(0);
      expect(harness.registry.awaitingCredential.size).toBe(1);

      // The same file does not start the build again.
      const index = harness.registry.engineStates.get(pkg);
      const again = await callPayload(handler, params("refused"));
      expect(again.payload.retrieval_reason).toBe("key-refused");
      expect(harness.registry.engineStates.get(pkg)).toBe(index);

      // A new key does, and the package answers lexically until it lands.
      writeCredential(live("key-one"));
      const during = await callPayload(handler, params("refused"));
      expect(during.isError).toBe(false);
      expect(during.payload.retrieval).toBe("lexical");
      expect(during.payload.sources.length).toBeGreaterThan(0);
      expect(
         await pollUntil(() => {
            const state = harness.registry.engineStates.get(pkg);
            return state?.status === "ready" && state.index.vectors.size > 0;
         }, 10_000),
      ).toBe(true);
      const after = await callPayload(handler, params("refused"));
      expect(after.payload.retrieval).toBe("semantic");
      expect(after.payload.retrieval_reason).toBeUndefined();
      expect(harness.registry.awaitingCredential.size).toBe(0);
   });

   it("a key the provider refuses after the build answers lexical, from the same index", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "deleted")).payload.retrieval).toBe(
         "semantic",
      );
      // The gateway deleted the key; the file is not cleared yet.
      refused.add("key-one");
      const { isError, payload } = await callPayload(
         handler,
         params("deleted"),
      );
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("lexical");
      expect(payload.retrieval_reason).toBe("key-refused");
      expect(payload.sources.length).toBeGreaterThan(0);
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

   it("an LLM key the provider refuses answers without the judge, not with an error", async () => {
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
      expect(isError).toBe(false);
      expect(payload.retrieval).toBe("semantic");
      expect(payload.judge_model).toBe("off");
      expect(payload.sources.length).toBeGreaterThan(0);
      expect(JSON.stringify(payload.warnings)).toContain(
         "refused the key in the file named by retrieval.llm.credentialFile",
      );
   });

   it("a key withdrawn after the build answers lexical with the reason, from the same index", async () => {
      writeCredential(live("key-one"));
      const pkg = (await compileFcjFixture()).pkg as Package;
      const handler = harness.handlerFor(pkg);
      expect((await untilBuilt(handler, "withdrawn")).payload.retrieval).toBe(
         "semantic",
      );
      writeCredential({ apiKey: null, reason: "gateway-not-routed" });
      seen.length = 0;
      const { payload } = await callPayload(handler, params("withdrawn"));
      expect(payload.retrieval).toBe("lexical");
      expect(payload.retrieval_reason).toBe("gateway-not-routed");
      expect(seen).toHaveLength(0);
      fs.rmSync(file);
      const gone = await callPayload(handler, params("withdrawn"));
      expect(gone.isError).toBe(true);
      expect(gone.payload.retrieval_reason).toBe("no-credential");
   });
});
