// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(preaggregate)` and `#@ preaggregate`, the retired spellings of
 * `#(rollup)`, through the real package path: each fails the load as
 * `preaggregate-retired`, the line naming the note as written, its file and line,
 * and the exact `#(rollup)` line to write; that line, written in its place,
 * loads and serves from the rollup, equal to live; and `#(rollup)` itself is
 * unaffected.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DATA_FILES, RAW_MODEL } from "./conformance/data";
import {
   freshLoadPool,
   loadFixture,
   withSwitch,
} from "../../../src/test_helpers/conformance/package_runner";

/** A model whose `total` measure carries `note`, on line 5. */
const model = (note: string) => `##! experimental { persistence }
import "raw.malloy"

source: orders is orders_raw extend {
  ${note}
  measure: total is amount.sum()
  measure: n is count()
}
`;

const QUERY =
   "run: orders -> { group_by: status; aggregate: total; order_by: status }";

/** The load failure of a model carrying `note`, or undefined when it loads. */
async function loadFailure(note: string): Promise<string | undefined> {
   try {
      const loader = await loadFixture({
         ...DATA_FILES,
         "raw.malloy": RAW_MODEL,
         "m.malloy": model(note),
      });
      await loader.dispose();
      return undefined;
   } catch (error) {
      return String(error);
   }
}

/** The rows `QUERY` answers live and from the rollup, with what served it. */
async function served(note: string) {
   const loader = await loadFixture({
      ...DATA_FILES,
      "raw.malloy": RAW_MODEL,
      "m.malloy": model(note),
   });
   try {
      const live = await loader.run("m.malloy", QUERY);
      const fixture = await loader.bind({ includeRollups: true });
      const answer = await fixture.run("m.malloy", QUERY);
      if ("error" in answer || "error" in live) {
         throw new Error(JSON.stringify({ answer, live }));
      }
      return {
         live: live.answer.rows,
         rows: answer.answer.rows,
         servedBy: answer.answer.servedBy,
      };
   } finally {
      await loader.dispose();
   }
}

/** The `#(rollup)` line a failure's rewrite names. */
function rewriteOf(failure: string): string {
   const match = /; write `([^`]+)`\. \[preaggregate-retired\]/.exec(failure);
   if (!match?.[1]) throw new Error(`no rewrite in: ${failure}`);
   return match[1];
}

describe("the retired rollup spellings, as a package loads them", () => {
   let restore: () => void = () => {};
   beforeAll(async () => {
      restore = withSwitch("cutover");
      await freshLoadPool();
   });
   afterAll(async () => {
      restore();
      await freshLoadPool();
   });

   const cases: Array<{ note: string; message: string; rewrite: string }> = [
      {
         note: '#(preaggregate) grain=["status"]',
         message:
            '`#(preaggregate) grain=["status"]` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#@ preaggregate grain="status" freshness.window="1h"',
         message:
            '`#@ preaggregate grain="status" freshness.window="1h"` is no longer read: `#@ preaggregate` is retired',
         rewrite: '#(rollup) grain=["status"] freshness.window="1h"',
      },
      {
         note: "#@ preaggregate",
         message:
            "`#@ preaggregate` is no longer read: `#@ preaggregate` is retired",
         rewrite: "#(rollup)",
      },
      {
         note: '#@ Preaggregate grain="status"',
         message:
            '`#@ Preaggregate grain="status"` is no longer read: `#@ preaggregate` is retired',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#(Preaggregate) grain=["status"]',
         message:
            '`#(Preaggregate) grain=["status"]` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#@ Preaggregate{grain="status"}',
         message:
            '`#@ Preaggregate{grain="status"}` is no longer read: `#@ preaggregate` is retired',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#(Preaggregate ) grain=["status"]',
         message:
            '`#(Preaggregate ) grain=["status"]` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#[preaggregate] grain=["status"]',
         message:
            '`#[preaggregate] grain=["status"]` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys',
         rewrite: '#(rollup) grain=["status"]',
      },
      {
         note: '#<preaggregate> grain=["status"]',
         message:
            '`#<preaggregate> grain=["status"]` is no longer read: `#(preaggregate)` is retired; `#(rollup)` takes the same keys',
         rewrite: '#(rollup) grain=["status"]',
      },
   ];

   for (const { note, message, rewrite } of cases) {
      it(`fails the load on ${note} (preaggregate-retired), with the exact rewrite`, async () => {
         const failure = await loadFailure(note);
         expect(failure).toContain(
            `m.malloy line 5: ${message}; write \`${rewrite}\`. [preaggregate-retired]`,
         );
      });
   }

   it("names a key #(rollup) has no equivalent for, and leaves it out", async () => {
      const failure = await loadFailure(
         '#@ preaggregate grain="status, region" refresh="incremental"',
      );
      expect(failure).toContain(
         "`#(rollup)` has no equivalent for refresh, so the rewrite leaves it out",
      );
      expect(rewriteOf(failure ?? "")).toBe(
         '#(rollup) grain=["status", "region"]',
      );
   });

   it("loads and serves the rewrite it names, equal to live", async () => {
      for (const note of [
         '#(preaggregate) grain=["status"]',
         '#@ preaggregate grain="status" freshness.window="1h"',
         '#@ preaggregate { grain="status, region" }',
      ]) {
         const rewrite = rewriteOf((await loadFailure(note)) ?? "");
         expect(await loadFailure(rewrite)).toBeUndefined();
         const run = await served(rewrite);
         expect(run.rows).toEqual(run.live);
         expect(run.servedBy).toBe("rollup");
      }
   });

   it("rewrites a namespace= to a name= in that schema, which loads", async () => {
      const rewrite = rewriteOf(
         (await loadFailure(
            '#@ preaggregate grain="status" namespace="main"',
         )) ?? "",
      );
      expect(rewrite).toBe('#(rollup) grain=["status"] name="main.by_status"');
      // It loads; the table it builds in that schema is
      // rollup_placement_key.spec.ts's (this fixture builds a rollup under
      // its name= as one identifier, so it cannot serve a container's).
      expect(await loadFailure(rewrite)).toBeUndefined();
   });

   it("fails namespace= on #(rollup), in any case, with the name= that loads in its place", async () => {
      for (const note of [
         '#(rollup) grain=["status"] namespace="main"',
         '#(rollup) grain=["status"] Namespace="main"',
         '#(rollup) grain=["status"] namespace="main" name="main.t"',
      ]) {
         const failure = (await loadFailure(note)) ?? "";
         expect([note, failure]).toEqual([
            note,
            expect.stringContaining("[rollup-retired-key]"),
         ]);
         expect(failure).toContain('has namespace="main", which is retired');
      }
      expect(
         await loadFailure('#(rollup) grain=["status"] namespace="main"'),
      ).toContain('write name="main.by_status" in its place');
      expect(
         await loadFailure('#(rollup) grain=["status"] name="main.by_status"'),
      ).toBeUndefined();
   });

   it("fails a block note in either retired spelling", async () => {
      for (const note of [
         '#|(preaggregate) grain=["status"]\n  |#',
         '#|@ preaggregate grain="status"\n  |#',
      ]) {
         const failure = (await loadFailure(note)) ?? "";
         expect([note, failure]).toEqual([
            note,
            expect.stringContaining(
               'write `#(rollup) grain=["status"]`. [preaggregate-retired]',
            ),
         ]);
      }
   });

   it("leaves #(rollup) as it was", async () => {
      expect(await loadFailure('#(rollup) grain=["status"]')).toBeUndefined();
      const run = await served('#(rollup) grain=["status"]');
      expect(run.rows).toEqual(run.live);
      expect(run.servedBy).toBe("rollup");
   });
});
