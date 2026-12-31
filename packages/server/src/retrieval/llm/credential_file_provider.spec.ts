// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The provider clients built over a credential file, against a real HTTP
 * endpoint on loopback: what reaches the wire is the oracle, not a stub of
 * fetch. Pins that the file's key, base URL and headers are read at each
 * call, that a header never replaces the client's own, and that neither the
 * key nor a header value appears in an error.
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
import { DEFAULT_EMBEDDING_MIN_SIMILARITY } from "../../config";
import {
   _clearCredentialFileCacheForTests,
   NoCredentialError,
} from "./credential_file";
import { ProviderCooldownError } from "./cooldown";
import { createChatModel, createEmbeddingModel } from "./registry";
import type {
   EmbeddingSettings,
   LlmSettings,
} from "../../settings/retrieval_config";

const NO_RETRY = {
   maxAttempts: 1,
   baseDelayMs: 0,
   maxDelayMs: 0,
   maxTotalDelayMs: 0,
   sleep: async () => {},
   random: () => 0,
};

interface Seen {
   url: string;
   headers: http.IncomingHttpHeaders;
}

let server: http.Server;
let base: string;
const seen: Seen[] = [];
let failWith: { status: number; body: string } | undefined;

beforeAll(async () => {
   server = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => (body += chunk));
      req.on("end", () => {
         seen.push({ url: req.url ?? "", headers: req.headers });
         if (failWith) {
            res.writeHead(failWith.status).end(failWith.body);
            return;
         }
         const parsed = JSON.parse(body) as { input?: string[] };
         const reply = req.url?.endsWith("/embeddings")
            ? {
                 data: (parsed.input ?? []).map((_, index) => ({
                    index,
                    embedding: [1, index],
                 })),
              }
            : {
                 choices: [{ message: { content: "hello" } }],
                 usage: { prompt_tokens: 1, completion_tokens: 1 },
              };
         res.writeHead(200, { "content-type": "application/json" });
         res.end(JSON.stringify(reply));
      });
   });
   await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
   base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
   await new Promise((resolve) => server.close(resolve));
});

let dir: string;
let file: string;

function writeCredential(content: unknown): void {
   const temp = `${file}.tmp`;
   fs.writeFileSync(temp, JSON.stringify(content), { mode: 0o600 });
   fs.renameSync(temp, file);
}

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "credential-provider-"));
   file = path.join(dir, "retrieval.json");
   seen.length = 0;
   failWith = undefined;
   _clearCredentialFileCacheForTests();
});

afterEach(() => {
   _clearCredentialFileCacheForTests();
   fs.rmSync(dir, { recursive: true, force: true });
});

const embeddingSettings = (): EmbeddingSettings => ({
   provider: "openai-compatible",
   model: "m-embed",
   dimensions: 2,
   // The configured base is unreachable: the file's must win.
   baseUrl: "http://127.0.0.1:9/v1",
   minSimilarity: DEFAULT_EMBEDDING_MIN_SIMILARITY,
   queryPrefix: "",
   documentPrefix: "",
   credentialFile: file,
});

const llmSettings = (): LlmSettings => ({
   provider: "openai",
   model: "m-chat",
   baseUrl: "http://127.0.0.1:9/v1",
   timeoutMs: 5_000,
   concurrency: 1,
   maxCallsPerSync: 10,
   maxCallsPerRequest: 10,
   credentialFile: file,
});

describe("the chat model's cooldown over a credential file", () => {
   const ask = (chat: ReturnType<typeof createChatModel>) =>
      chat.complete({ prompt: "p" }).catch((e: unknown) => e);

   it("holds under the credential that failed, and not under a replaced one", async () => {
      writeCredential({ baseUrl: `${base}/v1`, apiKey: "over-quota" });
      failWith = { status: 429, body: "{}" };
      const chat = createChatModel(llmSettings(), { retry: NO_RETRY });
      for (let i = 0; i < 3; i++) await ask(chat);
      expect(seen).toHaveLength(3);
      // The same key, written again: still refused, nothing sent.
      writeCredential({ apiKey: "over-quota", baseUrl: `${base}/v1` });
      expect(await ask(chat)).toBeInstanceOf(ProviderCooldownError);
      expect(seen).toHaveLength(3);

      // A new key is tried at once, and gets its own three failures.
      writeCredential({ baseUrl: `${base}/v1`, apiKey: "key-two" });
      for (let i = 0; i < 3; i++) {
         expect(await ask(chat)).not.toBeInstanceOf(ProviderCooldownError);
      }
      expect(seen).toHaveLength(6);
      expect(await ask(chat)).toBeInstanceOf(ProviderCooldownError);

      failWith = undefined;
      writeCredential({ baseUrl: `${base}/v1`, apiKey: "key-three" });
      expect(await ask(chat)).toMatchObject({ text: "hello" });
      expect(seen.at(-1)?.headers.authorization).toBe("Bearer key-three");
   });
});

describe("an embedding model over a credential file", () => {
   it("sends the file's key, base URL and headers, and never lets a header replace Authorization", async () => {
      writeCredential({
         baseUrl: `${base}/v1`,
         apiKey: "key-one",
         headers: {
            "x-example-header": "example-value",
            authorization: "Bearer from-a-header",
            "content-type": "text/plain",
         },
      });
      const model = createEmbeddingModel(embeddingSettings());
      expect(model.model).toBe("m-embed");
      expect(model.dimensions).toBe(2);
      await model.embedBatch(["a", "b"], 5_000, NO_RETRY);
      expect(seen).toHaveLength(1);
      expect(seen[0].url).toBe("/v1/embeddings");
      expect(seen[0].headers.authorization).toBe("Bearer key-one");
      expect(seen[0].headers["content-type"]).toBe("application/json");
      expect(seen[0].headers["x-example-header"]).toBe("example-value");
   });

   it("uses a rotated key on the next call, with the same model object", async () => {
      writeCredential({ baseUrl: `${base}/v1`, apiKey: "key-one" });
      const model = createEmbeddingModel(embeddingSettings());
      await model.embedBatch(["a"], 5_000, NO_RETRY);
      writeCredential({ baseUrl: `${base}/v1`, apiKey: "key-two-rotated" });
      await model.embedBatch(["a"], 5_000, NO_RETRY);
      expect(seen.map((s) => s.headers.authorization)).toEqual([
         "Bearer key-one",
         "Bearer key-two-rotated",
      ]);
   });

   it("sends nothing and throws NoCredentialError while the file holds no key", async () => {
      writeCredential({ apiKey: null, reason: "rotating" });
      const model = createEmbeddingModel(embeddingSettings());
      const error = await model
         .embedBatch(["a"], 5_000, NO_RETRY)
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(NoCredentialError);
      expect((error as NoCredentialError).status).toEqual({
         state: "withheld",
         reason: "rotating",
      });
      fs.rmSync(file);
      const missing = await model
         .embedBatch(["a"], 5_000, NO_RETRY)
         .catch((e: unknown) => e);
      expect(missing).toBeInstanceOf(NoCredentialError);
      expect(seen).toHaveLength(0);
   });

   it("keeps the key and every header value out of an error", async () => {
      writeCredential({
         baseUrl: `${base}/v1`,
         apiKey: "key-in-error",
         headers: { "x-example-end-user-id": "user-in-error" },
      });
      failWith = {
         status: 400,
         body: JSON.stringify({
            error: { message: "bad request for key-in-error by user-in-error" },
         }),
      };
      const model = createEmbeddingModel(embeddingSettings());
      const error = (await model
         .embedBatch(["a"], 5_000, NO_RETRY)
         .catch((e: unknown) => e)) as Error & { publicMessage?: string };
      const text = `${error.message} ${error.publicMessage ?? ""}`;
      expect(text).toContain("[REDACTED]");
      expect(text).not.toContain("key-in-error");
      expect(text).not.toContain("user-in-error");
   });

   it("scrubs a header value only when it is long enough to be a secret", async () => {
      writeCredential({
         baseUrl: `${base}/v1`,
         apiKey: "key-in-error",
         headers: { "x-example-env": "prod" },
      });
      failWith = { status: 400, body: "bad request in prod" };
      const model = createEmbeddingModel(embeddingSettings());
      const error = (await model
         .embedBatch(["a"], 5_000, NO_RETRY)
         .catch((e: unknown) => e)) as Error;
      expect(error.message).toContain("bad request in prod");
   });
});

describe("a chat model over a credential file", () => {
   it("sends the file's key, base URL and headers on each chat request", async () => {
      writeCredential({
         baseUrl: `${base}/v1`,
         apiKey: "chat-key",
         headers: { "x-example-header": "chat" },
      });
      const chat = createChatModel(llmSettings(), { retry: NO_RETRY });
      const reply = await chat.complete({ prompt: "hi" });
      expect(reply.text).toBe("hello");
      expect(seen[0].url).toBe("/v1/chat/completions");
      expect(seen[0].headers.authorization).toBe("Bearer chat-key");
      expect(seen[0].headers["x-example-header"]).toBe("chat");
   });

   it("keeps the key and every header value out of an error", async () => {
      writeCredential({
         baseUrl: `${base}/v1`,
         apiKey: "chat-key-in-error",
         headers: { "x-example-end-user-id": "chat-user-in-error" },
      });
      failWith = {
         status: 400,
         body: "rejected chat-key-in-error for chat-user-in-error",
      };
      const chat = createChatModel(llmSettings(), { retry: NO_RETRY });
      const error = (await chat
         .complete({ prompt: "hi" })
         .catch((e: unknown) => e)) as Error & { publicMessage?: string };
      const text = `${error.message} ${error.publicMessage ?? ""}`;
      expect(text).not.toContain("chat-key-in-error");
      expect(text).not.toContain("chat-user-in-error");
   });

   it("throws NoCredentialError before sending when the file holds no key", async () => {
      writeCredential({ apiKey: null, reason: "maintenance" });
      const chat = createChatModel(llmSettings(), { retry: NO_RETRY });
      const error = await chat.complete({ prompt: "hi" }).catch((e) => e);
      expect(error).toBeInstanceOf(NoCredentialError);
      expect(seen).toHaveLength(0);
   });
});
