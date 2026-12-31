// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { FailureCooldown, ProviderCooldownError } from "./cooldown";
import { createChatModel } from "./registry";
import type { LlmSettings } from "../../settings/retrieval_config";
import { instantRetry } from "../../test_helpers/fetch_stub";

function cooldown(threshold = 3, windowMs = 60_000) {
   const clock = { now: 1_000 };
   return {
      clock,
      gate: new FailureCooldown("openai", threshold, windowMs, () => clock.now),
   };
}

describe("FailureCooldown", () => {
   it("stays open below the threshold", () => {
      const { gate } = cooldown();
      gate.failure();
      gate.failure();
      expect(() => gate.check()).not.toThrow();
   });

   it("refuses for the window once the threshold is reached, naming the wait", () => {
      const { gate, clock } = cooldown(3, 60_000);
      for (let i = 0; i < 3; i++) gate.failure();
      clock.now += 1_500;
      let thrown: unknown;
      try {
         gate.check();
      } catch (e) {
         thrown = e;
      }
      expect(thrown).toBeInstanceOf(ProviderCooldownError);
      const error = thrown as ProviderCooldownError;
      expect(error.provider).toBe("openai");
      expect(error.retryInMs).toBe(58_500);
      expect(error.message).toBe(
         "openai is cooling down after repeated failures; retrying in 59s",
      );
   });

   it("reopens when the window has passed", () => {
      const { gate, clock } = cooldown(1, 10_000);
      gate.failure();
      expect(() => gate.check()).toThrow(ProviderCooldownError);
      clock.now += 10_000;
      expect(() => gate.check()).not.toThrow();
   });

   it("resets the run of failures on a success", () => {
      const { gate } = cooldown(2);
      gate.failure();
      gate.success();
      gate.failure();
      expect(() => gate.check()).not.toThrow();
   });

   it("starts a fresh count after tripping, so one more failure does not re-trip", () => {
      const { gate, clock } = cooldown(2, 1_000);
      gate.failure();
      gate.failure();
      clock.now += 1_000;
      gate.failure();
      expect(() => gate.check()).not.toThrow();
   });
});

describe("the chat model's cooldown", () => {
   const settings = (timeoutMs: number): LlmSettings => ({
      provider: "openai-compatible",
      model: "m-1",
      apiKey: "key",
      baseUrl: "https://llm.example.com/v1",
      timeoutMs,
      concurrency: 4,
      maxCallsPerSync: 10,
      maxCallsPerRequest: 20,
   });
   /** A vendor that never answers: each request ends only when aborted. */
   const silent = (async (_url: string | URL | Request, init?: RequestInit) =>
      new Promise<Response>((_resolve, reject) => {
         const signal = init?.signal;
         signal?.addEventListener("abort", () => reject(signal.reason));
      })) as unknown as typeof fetch;
   const once = { ...instantRetry(), maxAttempts: 1 };

   it("does not count calls the caller's own signal ended", async () => {
      const chat = createChatModel(settings(30_000), {
         fetchFn: silent,
         retry: once,
      });
      for (let i = 0; i < 5; i++) {
         await expect(
            chat.complete({ prompt: "x", signal: AbortSignal.timeout(5) }),
         ).rejects.toThrow();
      }
      const controller = new AbortController();
      const cancelled = chat.complete({
         prompt: "x",
         signal: controller.signal,
      });
      controller.abort(new Error("client went away"));
      await expect(cancelled).rejects.toThrow();
      // Still open: the next call reaches the vendor rather than the cooldown.
      await expect(
         chat.complete({ prompt: "x", signal: AbortSignal.timeout(5) }),
      ).rejects.not.toBeInstanceOf(ProviderCooldownError);
   });

   it("still counts the model's own timeout as an outage", async () => {
      const chat = createChatModel(settings(5), {
         fetchFn: silent,
         retry: once,
      });
      for (let i = 0; i < 3; i++) {
         await expect(chat.complete({ prompt: "x" })).rejects.toThrow();
      }
      await expect(chat.complete({ prompt: "x" })).rejects.toBeInstanceOf(
         ProviderCooldownError,
      );
   });
});
