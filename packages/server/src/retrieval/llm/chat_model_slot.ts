// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { getLlmSettings } from "../../config";
import { loadedRetrievalConfig } from "../../settings/retrieval_config";
import { credentialStatus, type CredentialStatus } from "./credential_file";
import { createChatModel } from "./registry";
import type { ChatModel } from "./types";
import type { LlmSettings } from "../../settings/retrieval_config";

const FAKE: LlmSettings = {
   provider: "openai-compatible",
   model: "test-model",
   timeoutMs: 30_000,
   concurrency: 4,
   maxCallsPerSync: 300,
   maxCallsPerRequest: 20,
};

/**
 * The chat model in force, owned by the RetrievalRegistry. Cached on a
 * settings fingerprint, as getEmbeddingProvider is, so a change to the
 * environment is seen on the next call and the model's cooldown state
 * survives between calls.
 */
export class ChatModelSlot {
   private cached: { fingerprint: string; model: ChatModel } | null = null;
   private testOverride: {
      model: ChatModel | null;
      settings?: LlmSettings;
   } | null = null;

   /**
    * The LLM settings in force, or null when every LLM feature is off: no
    * `retrieval.llm.provider`, or a provider that needs `LLM_API_KEY` and has
    * none. Nothing errors when it is off.
    */
   settings(): LlmSettings | null {
      if (this.testOverride)
         return this.testOverride.model
            ? (this.testOverride.settings ?? FAKE)
            : null;
      return getLlmSettings(loadedRetrievalConfig()?.llm);
   }

   /**
    * What the LLM credential file says now, or undefined when no file is
    * configured (or a spec forced the model). Settings with a file are on
    * whatever it holds, so a caller that must not send a request asks this.
    */
   credential(): CredentialStatus | undefined {
      if (this.testOverride) return undefined;
      const settings = this.settings();
      if (!settings?.credentialFile) return undefined;
      return credentialStatus(settings.credentialFile, "llm", {
         fallbackKey: settings.apiKey,
         keyless: settings.provider === "ollama",
      });
   }

   /** Whether a chat call can be sent now: no credential file, or one with a key. */
   live(): boolean {
      const credential = this.credential();
      return credential === undefined || credential.state === "live";
   }

   /** The process-wide chat model, or null when the LLM is off. */
   model(): ChatModel | null {
      if (this.testOverride) return this.testOverride.model;
      const settings = getLlmSettings(loadedRetrievalConfig()?.llm);
      if (!settings) {
         this.cached = null;
         return null;
      }
      const fingerprint = JSON.stringify(settings);
      if (!this.cached || this.cached.fingerprint !== fingerprint) {
         this.cached = { fingerprint, model: createChatModel(settings) };
      }
      return this.cached.model;
   }

   /** Test seam: force the chat model (or null) and the settings that go with it. */
   override(model: ChatModel | null, settings?: Partial<LlmSettings>): void {
      this.testOverride = {
         model,
         settings: settings ? { ...FAKE, ...settings } : undefined,
      };
   }

   /** Test seam: drop the override and the cached model. */
   reset(): void {
      this.testOverride = null;
      this.cached = null;
   }
}
