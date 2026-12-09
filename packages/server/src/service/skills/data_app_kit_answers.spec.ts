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
import { describe, expect, it } from "bun:test";
import path from "path";

const KIT = path.resolve(
   import.meta.dir,
   "../../../../../skills/malloy-html-data-apps/assets/data-app/kit",
);

// core.js runs in a browser page: give it the few globals it reads at load.
const g = globalThis as Record<string, unknown>;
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
g.Publisher = {
   query: async (
      _model: string,
      _q: string,
      opts: { meta: Record<string, unknown>; givens?: { USER: string } },
   ) => {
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
});
