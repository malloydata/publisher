// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * A page opened at a published version (`?versionId=`) keeps querying that
 * version (#1413). The runtime is evaluated in a vm sandbox with a stubbed
 * `fetch`, standing in for an in-app page at version 1.0.0.
 */
import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import path from "path";
import vm from "vm";

const SOURCE = readFileSync(path.join(import.meta.dir, "publisher.js"), "utf8");
const ORIGIN = "https://data.example";
const PREFIX = "/environments/e/packages/p/";
const LOOKUP = ORIGIN + "/api/v0/environments/e/packages/p?versionId=1.0.0";

type Answer = { status: number; body?: unknown } | "network-error";

/**
 * A page at `?versionId=1.0.0` whose version lookups answer `lookups` in
 * turn (the last one repeated), and whose queries answer one row.
 */
function pinnedPage(lookups: Answer[]) {
   const queryBodies: Record<string, unknown>[] = [];
   let lookupCount = 0;
   const warnings: string[] = [];
   const respond = (status: number, body: unknown) =>
      Promise.resolve({
         ok: status >= 200 && status < 300,
         status,
         statusText: String(status),
         json: () => Promise.resolve(body),
      });
   const fetch = (url: string, init?: { body?: string }) => {
      if (url === LOOKUP) {
         const answer = lookups[Math.min(lookupCount, lookups.length - 1)];
         lookupCount++;
         if (answer === "network-error")
            return Promise.reject(new TypeError("Failed to fetch"));
         return respond(answer.status, answer.body ?? {});
      }
      if (url.endsWith("/query")) {
         queryBodies.push(JSON.parse(init?.body ?? "{}"));
         return respond(200, { result: "[]" });
      }
      return Promise.reject(new Error("unexpected fetch " + url));
   };
   const sandbox: Record<string, unknown> = {
      fetch,
      location: {
         pathname: PREFIX + "index.html",
         href: ORIGIN + PREFIX + "index.html?versionId=1.0.0",
         origin: ORIGIN,
         search: "?versionId=1.0.0",
         reload: () => {},
      },
      URL,
      EventSource: class {
         addEventListener() {}
         close() {}
      },
      performance: { getEntriesByType: () => [] },
      console: { ...console, warn: (m: string) => warnings.push(m) },
      setInterval: () => 0,
      // The retry waits run at once.
      setTimeout: (fn: () => void) => {
         fn();
         return 0;
      },
      document: {
         visibilityState: "visible",
         readyState: "complete",
         body: null,
         documentElement: { scrollHeight: 0 },
         addEventListener: () => {},
         querySelectorAll: () => [],
      },
      addEventListener: () => {},
   };
   sandbox.self = sandbox;
   sandbox.top = sandbox;
   sandbox.window = sandbox;
   vm.runInContext(SOURCE, vm.createContext(sandbox), {
      filename: "publisher.js",
   });
   const publisher = (
      sandbox.window as {
         Publisher: {
            query: (model: string, query: string) => Promise<unknown>;
         };
      }
   ).Publisher;
   return {
      query: () => publisher.query("model.malloy", "run: t -> x"),
      versionsSent: () => queryBodies.map((b) => b.versionId),
      lookups: () => lookupCount,
      warnings,
   };
}

const PINNED: Answer = { status: 200, body: { versionId: "1.0.0" } };

describe("a page pinned to a published version (#1413)", () => {
   it("keeps its version after a transient 503 on the lookup", async () => {
      const page = pinnedPage([{ status: 503 }, PINNED]);
      for (let i = 0; i < 4; i++) await page.query();
      expect(page.versionsSent()).toEqual(["1.0.0", "1.0.0", "1.0.0", "1.0.0"]);
      // Asked again once, then kept.
      expect(page.lookups()).toBe(2);
   });

   it("keeps its version after a network error on the lookup", async () => {
      const page = pinnedPage(["network-error", PINNED]);
      await page.query();
      await page.query();
      expect(page.versionsSent()).toEqual(["1.0.0", "1.0.0"]);
   });

   it("fails a read it cannot pin rather than send it to latest, and pins the next once the server answers", async () => {
      const page = pinnedPage([
         { status: 503 },
         { status: 503 },
         { status: 503 },
         PINNED,
      ]);
      await expect(page.query()).rejects.toThrow(
         /could not confirm this page's version 1\.0\.0 \(HTTP 503\)/,
      );
      expect(page.versionsSent()).toEqual([]);
      await page.query();
      expect(page.versionsSent()).toEqual(["1.0.0"]);
   });

   it("queries latest when the version is not one of the package's", async () => {
      // A proxy's own `versionId` in the page's query string.
      for (const answer of [
         { status: 404 },
         { status: 400 },
         { status: 200, body: { versionId: "2.0.0" } },
      ]) {
         const page = pinnedPage([answer]);
         await page.query();
         await page.query();
         expect(page.versionsSent()).toEqual([undefined, undefined]);
         expect(page.lookups()).toBe(1);
      }
   });

   it("queries latest, as before, when the lookup is refused, and says so", async () => {
      const page = pinnedPage([{ status: 403 }]);
      await page.query();
      expect(page.versionsSent()).toEqual([undefined]);
      expect(page.warnings.join("\n")).toContain("HTTP 403");
   });
});
