// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   getEmbeddingConfig,
   getEmbeddingSettings,
   getLlmSettings,
   parseRetrievalConfig,
} from "../config";
import { setRetrievalConfig } from "./retrieval_config";
import {
   _clearEmbeddingProviderForTests,
   embeddingConfigured,
   getEmbeddingProvider,
} from "../retrieval/llm/embedding_provider";
import { installSettings, withSettings } from "../test_helpers/settings_env";

describe("retrieval.llm validation", () => {
   it("applies the documented defaults", () => {
      const cfg = parseRetrievalConfig({
         llm: { provider: "anthropic", model: "m" },
      });
      expect(cfg?.llm).toEqual({
         provider: "anthropic",
         model: "m",
         timeoutMs: 30_000,
         concurrency: 4,
         maxCallsPerSync: 300,
         maxCallsPerRequest: 20,
      });
   });

   it("reads every key, including digit strings from ${VAR} substitution", () => {
      const cfg = parseRetrievalConfig({
         llm: {
            provider: "vertex",
            model: "m",
            projectId: "p",
            location: "us-central1",
            timeoutMs: "1500",
            concurrency: 2,
            maxCallsPerSync: 10,
            maxCallsPerRequest: 3,
         },
      });
      expect(cfg?.llm).toMatchObject({
         provider: "vertex",
         projectId: "p",
         location: "us-central1",
         timeoutMs: 1500,
         concurrency: 2,
         maxCallsPerSync: 10,
         maxCallsPerRequest: 3,
      });
   });

   it("an empty llm block means off, not an error", () => {
      expect(parseRetrievalConfig({ llm: {} })).toEqual({});
   });

   it("rejects an unknown provider with the valid list and a fix", () => {
      expect(() =>
         parseRetrievalConfig({ llm: { provider: "cohere", model: "m" } }),
      ).toThrow(
         'Invalid retrieval.llm.provider: expected one of openai, openai-compatible, ollama, anthropic, google, vertex, got "cohere". Fix:',
      );
   });

   it("rejects keys without a provider", () => {
      expect(() => parseRetrievalConfig({ llm: { model: "m" } })).toThrow(
         "Invalid retrieval.llm.provider: expected one of",
      );
   });

   it("requires a model", () => {
      expect(() =>
         parseRetrievalConfig({ llm: { provider: "openai" } }),
      ).toThrow("Invalid retrieval.llm.model: expected a non-empty string");
   });

   it("requires baseUrl for openai-compatible and projectId+location for vertex", () => {
      expect(() =>
         parseRetrievalConfig({
            llm: { provider: "openai-compatible", model: "m" },
         }),
      ).toThrow("Invalid retrieval.llm.baseUrl");
      expect(() =>
         parseRetrievalConfig({ llm: { provider: "vertex", model: "m" } }),
      ).toThrow("needs projectId and location");
   });

   it("rejects a bad URL, a non-positive number and an unknown key", () => {
      expect(() =>
         parseRetrievalConfig({
            llm: { provider: "ollama", model: "m", baseUrl: "not a url" },
         }),
      ).toThrow("Invalid retrieval.llm.baseUrl: expected a URL");
      expect(() =>
         parseRetrievalConfig({
            llm: { provider: "ollama", model: "m", concurrency: 0 },
         }),
      ).toThrow(
         "Invalid retrieval.llm.concurrency: expected a positive integer, got 0. Fix:",
      );
      // apiKey is the settings registry's (retrieval.llm.apiKey), not this parser's.
      expect(
         parseRetrievalConfig({
            llm: { provider: "ollama", model: "m", apiKey: "${LLM_KEY}" },
         })?.llm,
      ).not.toHaveProperty("apiKey");
      expect(() =>
         parseRetrievalConfig({
            llm: { provider: "ollama", model: "m", maxCalls: 5 },
         }),
      ).toThrow(
         "Invalid retrieval.llm: unknown key 'maxCalls'. Valid keys: provider, model, baseUrl, projectId, location, timeoutMs, concurrency, maxCallsPerSync, maxCallsPerRequest, credentialFile, apiKey",
      );
   });

   it("maxCallsPerRequest defaults to 20 and must be a positive integer", () => {
      const llm = { provider: "ollama", model: "m" };
      expect(parseRetrievalConfig({ llm })?.llm?.maxCallsPerRequest).toBe(20);
      expect(
         parseRetrievalConfig({ llm: { ...llm, maxCallsPerRequest: "7" } })?.llm
            ?.maxCallsPerRequest,
      ).toBe(7);
      for (const bad of [0, -1, 2.5, "many"]) {
         expect(() =>
            parseRetrievalConfig({ llm: { ...llm, maxCallsPerRequest: bad } }),
         ).toThrow(
            `Invalid retrieval.llm.maxCallsPerRequest: expected a positive integer, got ${JSON.stringify(bad)}. Fix: set it to e.g. 20`,
         );
      }
   });
});

describe("retrieval.embedding validation, and the retired blocks", () => {
   it("accepts provider, model, dimensions and both prefixes", () => {
      expect(
         parseRetrievalConfig({
            embedding: {
               provider: "ollama",
               model: "nomic-embed-text",
               dimensions: 768,
               queryPrefix: "search_query: ",
               documentPrefix: "search_document: ",
            },
         })?.embedding,
      ).toEqual({
         provider: "ollama",
         model: "nomic-embed-text",
         dimensions: 768,
         queryPrefix: "search_query: ",
         documentPrefix: "search_document: ",
      });
   });

   it("timeoutMs is optional and must be a positive integer", () => {
      const embedding = { provider: "ollama", model: "bge-m3" };
      expect(
         parseRetrievalConfig({ embedding })?.embedding?.timeoutMs,
      ).toBeUndefined();
      expect(
         parseRetrievalConfig({
            embedding: { ...embedding, timeoutMs: "120000" },
         })?.embedding?.timeoutMs,
      ).toBe(120_000);
      for (const bad of [0, -1, 2.5, "soon"]) {
         expect(() =>
            parseRetrievalConfig({
               embedding: { ...embedding, timeoutMs: bad },
            }),
         ).toThrow(
            `Invalid retrieval.embedding.timeoutMs: expected a positive integer, got ${JSON.stringify(bad)}.`,
         );
      }
   });

   it("prefixes default to empty strings", () => {
      expect(
         parseRetrievalConfig({ embedding: { dimensions: 512 } })?.embedding,
      ).toEqual({ dimensions: 512, queryPrefix: "", documentPrefix: "" });
   });

   it("anthropic cannot embed", () => {
      expect(() =>
         parseRetrievalConfig({
            embedding: { provider: "anthropic", model: "m" },
         }),
      ).toThrow('"anthropic" has no embeddings API');
   });

   it("a non-OpenAI provider needs a model", () => {
      expect(() =>
         parseRetrievalConfig({ embedding: { provider: "google" } }),
      ).toThrow(
         'Invalid retrieval.embedding.model: provider "google" needs one',
      );
      // OpenAI has a default.
      expect(() =>
         parseRetrievalConfig({ embedding: { provider: "openai" } }),
      ).not.toThrow();
   });

   it("a retired indexing or egress block, whatever it says, loads and is not read", () => {
      // The settings layer warns about the retired key (settings.spec.ts).
      for (const retired of [
         { egress: { preset: "full" } },
         { egress: { preset: "wide", code: true } },
         { egress: null },
         { indexing: { maxEntities: 20000 } },
         { indexing: { maxEntities: "lots" } },
         { indexing: 5 },
      ]) {
         expect(parseRetrievalConfig(retired)).toEqual({});
      }
      expect(
         parseRetrievalConfig({
            indexing: { maxEntities: 20000 },
            embedding: { dimensions: 512 },
         }),
      ).toEqual({
         embedding: { dimensions: 512, queryPrefix: "", documentPrefix: "" },
      });
   });
});

describe("settings resolution and precedence", () => {
   // No LLM or embedding variable is set unless a case installs one.
   let restoreSettings: () => void;
   beforeEach(() => {
      restoreSettings = installSettings().restore;
      setRetrievalConfig(undefined);
      _clearEmbeddingProviderForTests();
   });
   afterEach(() => {
      restoreSettings();
      setRetrievalConfig(undefined);
      _clearEmbeddingProviderForTests();
   });

   it("LLM is off with no provider, with a keyed provider and no key, and never errors", () => {
      expect(getLlmSettings(undefined)).toBeNull();
      const cfg = parseRetrievalConfig({
         llm: { provider: "anthropic", model: "m" },
      })!;
      expect(getLlmSettings(cfg.llm)).toBeNull();
   });

   it("LLM is on with a key, and with no key for ollama and vertex", () => {
      const keyed = parseRetrievalConfig({
         llm: { provider: "anthropic", model: "m" },
      })!;
      withSettings({ env: { LLM_API_KEY: "  sk-llm  " } }, () => {
         expect(getLlmSettings(keyed.llm)?.apiKey).toBe("sk-llm");
      });
      const ollama = parseRetrievalConfig({
         llm: { provider: "ollama", model: "llama" },
      })!;
      expect(getLlmSettings(ollama.llm)?.apiKey).toBeUndefined();
      const vertex = parseRetrievalConfig({
         llm: {
            provider: "vertex",
            model: "m",
            projectId: "p",
            location: "l",
         },
      })!;
      expect(getLlmSettings(vertex.llm)).not.toBeNull();
   });

   it("an ambient OPENAI_API_KEY does not turn anything on", () => {
      // Set where a live read would see it and in the settings' variables.
      const before = process.env.OPENAI_API_KEY;
      process.env.OPENAI_API_KEY = "sk-ambient";
      try {
         const cfg = parseRetrievalConfig({
            llm: { provider: "openai", model: "m" },
         })!;
         withSettings({ env: { OPENAI_API_KEY: "sk-ambient" } }, () => {
            expect(getLlmSettings(cfg.llm)).toBeNull();
            expect(getEmbeddingSettings(undefined)).toBeNull();
         });
      } finally {
         if (before === undefined) delete process.env.OPENAI_API_KEY;
         else process.env.OPENAI_API_KEY = before;
      }
   });

   it("embedding env variables alone still work (the fallback)", () => {
      withSettings(
         {
            env: {
               EMBEDDING_API_KEY: "sk-e",
               EMBEDDING_API_BASE: "https://env.example.com/v1/",
               EMBEDDING_MODEL: "env-model",
               EMBEDDING_DIMENSIONS: "256",
            },
         },
         () => {
            expect(getEmbeddingConfig()).toMatchObject({
               apiKey: "sk-e",
               baseUrl: "https://env.example.com/v1",
               model: "env-model",
               dimensions: 256,
            });
         },
      );
   });

   it("a variable wins over the matching file key, and the file fills what no variable gives", () => {
      const env = {
         EMBEDDING_API_KEY: "sk-e",
         PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL: "https://env.example.com/v1",
         PUBLISHER_RETRIEVAL_EMBEDDING_MODEL: "env-model",
      };
      // The block is the settings' config file too, as at startup.
      const block = {
         provider: "openai-compatible",
         baseUrl: "https://file.example.com/v1",
         model: "file-model",
         dimensions: 512,
      };
      const file = parseRetrievalConfig({ embedding: block })!.embedding;
      withSettings({ env, file: { retrieval: { embedding: block } } }, () => {
         expect(getEmbeddingConfig(file)).toMatchObject({
            baseUrl: "https://env.example.com/v1",
            model: "env-model",
            dimensions: 512,
         });
      });
   });

   it("fails an old variable that differs from the file, rather than either winning", () => {
      const block = { model: "file-model" };
      const file = parseRetrievalConfig({ embedding: block })!.embedding;
      withSettings(
         {
            env: { EMBEDDING_API_KEY: "sk-e", EMBEDDING_MODEL: "env-model" },
            file: { retrieval: { embedding: block } },
         },
         () => {
            expect(() => getEmbeddingConfig(file)).toThrow(
               "retrieval.embedding.model is given different values under its old and new names",
            );
         },
      );
   });

   it("the default embedding model stays text-embedding-3-small and dimensions stay unset", () => {
      const cfg = withSettings({ env: { EMBEDDING_API_KEY: "sk-e" } }, () =>
         getEmbeddingConfig(),
      );
      expect(cfg?.model).toBe("text-embedding-3-small");
      expect(cfg?.baseUrl).toBe("https://api.openai.com/v1");
      expect(cfg?.dimensions).toBeUndefined();
   });

   it("ollama needs no key and defaults to the local endpoint, not OpenAI's", () => {
      // The block is the settings' config file too: the model is read there.
      const block = {
         embedding: { provider: "ollama", model: "nomic-embed-text" },
      };
      const file = parseRetrievalConfig(block)!.embedding;
      const settings = withSettings({ file: { retrieval: block } }, () =>
         getEmbeddingSettings(file),
      );
      expect(settings).toMatchObject({
         provider: "ollama",
         model: "nomic-embed-text",
         baseUrl: "http://localhost:11434/v1",
         apiKey: undefined,
      });
   });

   it("google needs EMBEDDING_API_KEY; vertex does not", () => {
      // Each block is the settings' config file too, as at startup.
      const googleBlock = { provider: "google", model: "e" };
      const google = parseRetrievalConfig({
         embedding: googleBlock,
      })!.embedding;
      const file = (block: object) => ({ retrieval: { embedding: block } });
      withSettings({ file: file(googleBlock) }, () => {
         expect(getEmbeddingSettings(google)).toBeNull();
      });
      withSettings(
         { env: { EMBEDDING_API_KEY: "gk" }, file: file(googleBlock) },
         () => {
            expect(getEmbeddingSettings(google)?.apiKey).toBe("gk");
         },
      );
      const vertexBlock = {
         provider: "vertex",
         model: "e",
         projectId: "p",
         location: "l",
         dimensions: 512,
      };
      const vertex = parseRetrievalConfig({
         embedding: vertexBlock,
      })!.embedding;
      withSettings({ file: file(vertexBlock) }, () => {
         expect(getEmbeddingSettings(vertex)).toMatchObject({
            provider: "vertex",
            model: "e",
            dimensions: 512,
            projectId: "p",
         });
      });
   });

   it("google and vertex never read the OpenAI-compatible variables", () => {
      // A deployment that moved from an OpenAI-compatible provider to Google
      // in the file and kept its variables: the Google key and the text
      // embedded must not go to the old endpoint.
      const leftovers = {
         EMBEDDING_API_KEY: "gk",
         EMBEDDING_MODEL: "text-embedding-3-small",
         EMBEDDING_API_BASE: "https://api.openai.com/v1",
         EMBEDDING_DIMENSIONS: "512",
      };
      const withModel = { provider: "google", model: "gemini-embedding-001" };
      // An old variable that disagrees with the file fails startup, as any
      // old name does, rather than reaching a request.
      withSettings(
         { env: leftovers, file: { retrieval: { embedding: withModel } } },
         () => {
            expect(() =>
               getEmbeddingSettings(
                  parseRetrievalConfig({ embedding: withModel })!.embedding,
               ),
            ).toThrow(
               'retrieval.embedding.model is given different values under its old and new names: EMBEDDING_MODEL ("text-embedding-3-small")',
            );
         },
      );
      withSettings(
         {
            env: {
               EMBEDDING_API_KEY: leftovers.EMBEDDING_API_KEY,
               EMBEDDING_API_BASE: leftovers.EMBEDDING_API_BASE,
               EMBEDDING_DIMENSIONS: leftovers.EMBEDDING_DIMENSIONS,
            },
            file: { retrieval: { embedding: withModel } },
         },
         () => {
            const settings = getEmbeddingSettings(
               parseRetrievalConfig({ embedding: withModel })!.embedding,
            );
            expect(settings).toMatchObject({
               provider: "google",
               model: "gemini-embedding-001",
               apiKey: "gk",
            });
            expect(settings?.baseUrl).toBeUndefined();
            expect(settings?.dimensions).toBeUndefined();
         },
      );
      // A current name is a deliberate override, and is read.
      withSettings(
         {
            env: {
               EMBEDDING_API_KEY: "gk",
               PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL: "https://proxy.test/v1",
            },
            file: { retrieval: { embedding: withModel } },
         },
         () => {
            expect(
               getEmbeddingSettings(
                  parseRetrievalConfig({ embedding: withModel })!.embedding,
               )?.baseUrl,
            ).toBe("https://proxy.test/v1");
         },
      );
   });

   it("prefixes from the file reach the settings and the provider", () => {
      setRetrievalConfig(
         parseRetrievalConfig({
            embedding: { queryPrefix: "q: ", documentPrefix: "d: " },
         }),
      );
      withSettings({ env: { EMBEDDING_API_KEY: "sk-e" } }, () => {
         expect(embeddingConfigured()).toBe(true);
         const provider = getEmbeddingProvider();
         expect(provider?.queryPrefix).toBe("q: ");
         expect(provider?.documentPrefix).toBe("d: ");
      });
   });

   it("getEmbeddingProvider follows a changed file setting on the next call", () => {
      // The model is read through the settings, so each block is their
      // config file too, as at startup.
      const modelFor = (model: string) => {
         const block = { embedding: { model } };
         setRetrievalConfig(parseRetrievalConfig(block));
         return withSettings(
            { env: { EMBEDDING_API_KEY: "sk-e" }, file: { retrieval: block } },
            () => getEmbeddingProvider()?.model,
         );
      };
      expect(modelFor("model-a")).toBe("model-a");
      expect(modelFor("model-b")).toBe("model-b");
   });
});
