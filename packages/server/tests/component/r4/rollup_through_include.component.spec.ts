// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(rollup)` on a base's measure, read by a query on a source refining
 * that base by every kind of hop, declared in the base's file, in another
 * file, or in a file a curated `index.malloy` publishes without importing
 * the base. Through the real package path (plan, build, bind, router).
 *
 * Publisher read a source's parent from its declaration's text, and that
 * reader knew only `<name> is <base>` and `<name> is <base> extend { … }`.
 * `X is Y include { … }`, with or without a trailing `extend`, had no parent,
 * so a query on X never reached Y's rollup and answered live. The parent is
 * now read from Malloy's own parse tree.
 *
 * The oracle is the same server's live answer: equal rows, answered from the
 * rollup, and never an error where live answers. An `include` that makes a
 * grain dimension private keeps it private on the rollup: a query grouping
 * by it is refused as live refuses it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   freshLoadPool,
   type LoadedFixture,
   loadFixture,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import { rowDifference } from "./harness";

const ORDERS =
   "id,amount,region\n1,10,east\n2,20,west\n3,30,east\n4,5,west\n5,7,north\n";

const FLAG = "##! experimental.access_modifiers\n";

const BASE = `source: orders is duckdb.table('orders.csv') extend {
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}
`;

/** One source per hop, each over `orders`. */
const DERIVED = `source: o_extend is orders extend { dimension: loud is upper(region) }
source: o_include is orders include { public: region, total; private: * }
source: o_include_extend is orders include { public: region, total; internal: * } extend {
  dimension: loud is upper(region)
}
source: o_rename is orders
source: o_private is orders include { public: total; private: * }
source: o_except is orders extend { except: region }
`;

const DERIVED_NAMES = [
   "o_extend",
   "o_include",
   "o_include_extend",
   "o_rename",
   "o_private",
   "o_except",
];

interface Layout {
   label: string;
   files: Record<string, string>;
   /** The model every query runs in. */
   model: string;
}

const LAYOUTS: Layout[] = [
   {
      label: "declared in the base's own file",
      files: { "m.malloy": FLAG + BASE + DERIVED, "orders.csv": ORDERS },
      model: "m.malloy",
   },
   {
      label: "declared in another file",
      files: {
         "m.malloy": FLAG + BASE,
         "d.malloy": `${FLAG}import "m.malloy"\n${DERIVED}`,
         "orders.csv": ORDERS,
      },
      model: "d.malloy",
   },
   {
      label: "published by a curated index.malloy that does not import the base",
      files: {
         "m.malloy": FLAG + BASE,
         "d.malloy": `${FLAG}import "m.malloy"\n${DERIVED}`,
         "index.malloy": `${FLAG}import "d.malloy"\nexport { ${DERIVED_NAMES.join(", ")} }\n`,
         "orders.csv": ORDERS,
      },
      model: "index.malloy",
   },
];

interface Query {
   name: string;
   malloy: string;
   /** `rollup` when it must answer from the rollup; `refused` as live is. */
   expect: "rollup" | "refused";
}

const QUERIES: Query[] = [
   ...["o_extend", "o_include", "o_include_extend", "o_rename"].map(
      (s): Query => ({
         name: `${s} by region`,
         malloy: `run: ${s} -> { group_by: region; aggregate: total }`,
         expect: "rollup",
      }),
   ),
   {
      name: "o_extend by its own dimension over the grain",
      malloy: "run: o_extend -> { group_by: loud; aggregate: total }",
      expect: "rollup",
   },
   {
      name: "o_include_extend by its own dimension over the grain",
      malloy: "run: o_include_extend -> { group_by: loud; aggregate: total }",
      expect: "rollup",
   },
   {
      name: "o_private's total",
      malloy: "run: o_private -> { aggregate: total }",
      expect: "rollup",
   },
   {
      name: "o_private by its private grain dimension",
      malloy: "run: o_private -> { group_by: region; aggregate: total }",
      expect: "refused",
   },
   {
      name: "o_except's total",
      malloy: "run: o_except -> { aggregate: total }",
      expect: "rollup",
   },
   {
      name: "o_except by the grain dimension it leaves out",
      malloy: "run: o_except -> { group_by: region; aggregate: total }",
      expect: "refused",
   },
];

function rowsOf(o: Outcome | undefined): Record<string, unknown>[] {
   return o && "answer" in o ? o.answer.rows : [];
}

function describeOutcome(o: Outcome | undefined): string {
   if (!o) return "no outcome";
   if ("error" in o) return `error: ${o.error}`;
   return `${o.answer.servedBy} ${JSON.stringify(o.answer.declines ?? o.answer.servedSkip ?? {})}`;
}

for (const layout of LAYOUTS) {
   describe(`a rollup on a base's measure, read through each hop ${layout.label}`, () => {
      let restore: () => void;
      let loader: Awaited<ReturnType<typeof loadFixture>> | undefined;
      let fixture: LoadedFixture | undefined;
      const live: Record<string, Outcome> = {};
      const served: Record<string, Outcome> = {};

      beforeAll(async () => {
         restore = installSettings({ env: {} }).restore;
         await freshLoadPool();
         loader = await loadFixture(layout.files);
         for (const q of QUERIES) {
            live[q.name] = await loader.run(layout.model, q.malloy);
         }
         fixture = await loader.bind({ includeRollups: true });
         for (const q of QUERIES) {
            served[q.name] = await fixture.run(layout.model, q.malloy);
         }
      }, 600_000);

      afterAll(async () => {
         await fixture?.dispose();
         await loader?.dispose().catch(() => {});
         restore?.();
         await freshLoadPool();
      });

      it("builds the rollup", () => {
         expect(fixture?.buildErrors).toEqual({});
         expect(fixture?.built.map((b) => b.name)).toHaveLength(1);
      });

      for (const q of QUERIES) {
         it(`${q.name}: ${q.expect === "rollup" ? "answers from the rollup, equal to live" : "is refused, as live refuses it"}`, () => {
            const before = live[q.name];
            const after = served[q.name];
            if (q.expect === "refused") {
               expect(before && "error" in before).toBe(true);
               expect(after && "error" in after).toBe(true);
               return;
            }
            expect(describeOutcome(before)).toStartWith("live");
            expect(describeOutcome(after)).toStartWith("rollup");
            expect(rowsOf(after).length).toBeGreaterThan(0);
            expect(
               rowDifference(rowsOf(before), rowsOf(after)),
            ).toBeUndefined();
         });
      }
   });
}
