// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The data app kit's record of what Publisher said about each answer
 * (skills/malloy-html-data-apps/assets/data-app/kit/core.js). Answers are
 * cached per givens and query text, so what a block's info mark says about an
 * answer (where it was served from, how long it took) is kept by the same key:
 * a page that changes its givens must not show another caller's timing.
 */
import { afterAll, describe, expect, it } from "bun:test";
import path from "path";

const KIT = path.resolve(
   import.meta.dir,
   "../../../../../skills/malloy-html-data-apps/assets/data-app/kit",
);

// core.js runs in a browser page: give it the few globals it reads at load,
// and put back what was there after, since bun runs every spec in one process.
const g = globalThis as Record<string, unknown>;
const GLOBALS = [
   "window",
   "location",
   "document",
   "matchMedia",
   "MutationObserver",
   "Publisher",
] as const;
const saved = new Map(
   GLOBALS.filter((name) => name in g).map((name) => [name, g[name]]),
);
afterAll(() => {
   for (const name of GLOBALS) {
      if (saved.has(name)) g[name] = saved.get(name);
      else delete g[name];
   }
});
const replies: Record<string, { servedFrom: string; executionTimeMs: number }> =
   {
      alice: { servedFrom: "storage", executionTimeMs: 5 },
      bob: { servedFrom: "database", executionTimeMs: 900 },
   };
g.window ??= { d3: {} };
g.location ??= { search: "" };
g.document ??= { documentElement: { dataset: {} } };
g.matchMedia ??= () => ({ addEventListener() {} });
g.MutationObserver ??= class {
   observe() {}
};
/** Set by a test to hold every request until it lets them go. */
let gate: Promise<void> | undefined;
const sent: { q: string; user?: string }[] = [];
g.Publisher = {
   query: async (
      _model: string,
      q: string,
      opts: { meta: Record<string, unknown>; givens?: { USER: string } },
   ) => {
      sent.push({ q, user: opts.givens?.USER });
      if (gate) await gate;
      Object.assign(opts.meta, replies[opts.givens?.USER ?? "alice"]);
      return [{ n: 1 }];
   },
};

const S = await import(path.join(KIT, "state.js"));
const core = await import(path.join(KIT, "core.js"));

describe("what the kit records about each answer", () => {
   it("keeps each caller's served-from and timing apart for the same query text", async () => {
      let user = "alice";
      S.configure({
         source: "s",
         model: "m.malloy",
         metrics: { n: {} },
         pages: [{ id: "overview" }],
         givens: () => ({ USER: user }),
      });
      const q = "run: s -> { aggregate: n }";
      await core.query(q);
      user = "bob";
      await core.query(q);

      user = "alice";
      expect(core.answeredFor(q)).toEqual({
         servedFrom: "storage",
         ms: 5,
         path: null,
      });
      user = "bob";
      expect(core.answeredFor(q)).toEqual({
         servedFrom: "database",
         ms: 900,
         path: null,
      });
   });

   it("files an answer under the givens it was asked with, though the page changes them while it waits", async () => {
      // Four requests in flight hold the fifth in the queue. The page then
      // changes its givens object in place: the queued request still sends,
      // and is filed under, the givens it was asked with.
      let release = () => {};
      gate = new Promise((resolve) => (release = resolve));
      const givens = { USER: "bob" };
      S.configure({
         source: "s",
         model: "m.malloy",
         metrics: { n: {} },
         pages: [{ id: "overview" }],
         givens,
      });
      const busy = [1, 2, 3, 4].map((n) =>
         core.query(`run: s -> { aggregate: n${n} }`),
      );
      const q = "run: s -> { aggregate: queued }";
      const queued = core.query(q);
      givens.USER = "alice";
      release();
      await Promise.all([...busy, queued]);
      gate = undefined;

      expect(sent.find((r) => r.q === q)?.user).toBe("bob");
      givens.USER = "bob";
      expect(core.answeredFor(q)).toEqual({
         servedFrom: "database",
         ms: 900,
         path: null,
      });
      givens.USER = "alice";
      expect(core.answeredFor(q)).toBeUndefined();
   });
});
