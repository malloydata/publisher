// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   executeTest,
   goldenPath,
   malloyLiteral,
   renderDiff,
   type QueryAnswer,
   type QueryPort,
   type QueryRequest,
   type TestContext,
} from "./execute";
import type { TestPlacement } from "../core/annotations/test_keys";
import { readTestNote, type TestDeclaration } from "./test_note";

function declare(
   text: string,
   placement: TestPlacement = "query",
   subject = "q",
): TestDeclaration {
   const { tests, findings } = readTestNote(text, placement, subject);
   expect(findings).toEqual([]);
   expect(tests).toHaveLength(1);
   return tests[0];
}

function context(over: Partial<TestContext> = {}): TestContext {
   return {
      mode: "fixtures",
      packageDir: "/nonexistent",
      modelPath: "models/orders.malloy",
      inTestFile: false,
      ordered: () => false,
      affects: () => [],
      defaultGivens: {},
      secureGivens: new Set(),
      update: false,
      goldensRead: new Set(),
      ...over,
   };
}

/** A port that answers each request in turn (the last one repeats), and records them. */
function fakePort(
   ...answers: QueryAnswer[]
): QueryPort & { requests: QueryRequest[] } {
   const requests: QueryRequest[] = [];
   return {
      requests,
      async run(request) {
         requests.push(request);
         return answers[Math.min(requests.length - 1, answers.length - 1)];
      },
   };
}

const rows = (
   r: Record<string, unknown>[],
   keys: string[] = [],
   sql?: string,
): QueryAnswer => ({
   rows: r,
   keys,
   ...(sql ? { sql } : {}),
});
const refusal = (outcome: string, code?: string): QueryAnswer => ({
   refused: {
      outcome,
      ...(code ? { code } : {}),
      message: `refused: ${outcome}\nmore`,
   },
});
const failures = (n: number) => rows([{ failures: n }]);

describe("executeTest: a named query", () => {
   it("expect.rows passes on equal rows, running the named query as the system", async () => {
      const port = fakePort(rows([{ revenue: 490.75, n: 6 }]));
      const out = await executeTest(
         declare(
            "#(test) expect.rows=[{ revenue=490.75 n=6 }]",
            "query",
            "gross",
         ),
         context(),
         port,
      );
      expect(out).toEqual({
         status: "passed",
         failures: 0,
         details: [],
         runAs: "system",
         actual: "0",
      });
      expect(port.requests).toEqual([
         {
            modelPath: "models/orders.malloy",
            queryName: "gross",
            givens: {},
            system: true,
            liftSurface: false,
         },
      ]);
   });

   it("expect.rows fails with a diff and a reproduce line", async () => {
      const out = await executeTest(
         declare("#(test) expect.rows=[{ revenue=455.75 }]", "query", "gross"),
         context(),
         fakePort(rows([{ revenue: 490.75 }])),
      );
      expect(out.status).toBe("failed");
      expect(out.failures).toBe(1);
      expect(out.details).toEqual([
         "~ row: revenue expected 455.75, got 490.75",
      ]);
      expect(out.reproduce).toBe("run: `gross`");
   });

   it("expect.empty passes on no rows and fails showing the rows on fixtures", async () => {
      const t = declare("#(test) expect.empty");
      expect((await executeTest(t, context(), fakePort(rows([])))).status).toBe(
         "passed",
      );
      const out = await executeTest(
         t,
         context(),
         fakePort(rows([{ id: 7 }, { id: 8 }])),
      );
      expect(out.status).toBe("failed");
      expect(out.failures).toBe(2);
      expect(out.details).toEqual(["row: id=7", "row: id=8"]);
   });

   it("a test file's query lifts the surface", async () => {
      const port = fakePort(rows([]));
      await executeTest(
         declare("#(test) expect.empty"),
         context({ inTestFile: true }),
         port,
      );
      expect(port.requests[0].liftSurface).toBe(true);
   });

   it("an expected refusal passes, and runs as the caller", async () => {
      const port = fakePort(refusal("denied_lock"));
      const out = await executeTest(
         declare('#(test) expect.refused="denied_lock"'),
         context(),
         port,
      );
      expect(out.status).toBe("passed");
      expect(port.requests[0].system).toBe(false);
   });

   it("a refusal with the wrong outcome or code fails", async () => {
      const wrong = await executeTest(
         declare('#(test) expect.refused="denied_lock"'),
         context(),
         fakePort(refusal("denied_filter")),
      );
      expect(wrong.status).toBe("failed");
      expect(wrong.message).toContain("refused as denied_filter");
      expect(wrong.details).toEqual(["refused: denied_filter"]);
      const code = await executeTest(
         declare('#(test) expect.refused="denied_lock" expect.error="A"'),
         context(),
         fakePort(refusal("denied_lock", "B")),
      );
      expect(code.status).toBe("failed");
   });

   it("an expected refusal that answers fails", async () => {
      const out = await executeTest(
         declare('#(test) expect.refused="denied_lock"'),
         context(),
         fakePort(rows([{ a: 1 }])),
      );
      expect(out.status).toBe("failed");
      expect(out.message).toContain("expected a refusal");
   });

   it("an unexpected refusal is not_run", async () => {
      const out = await executeTest(
         declare("#(test) expect.empty"),
         context(),
         fakePort(refusal("denied_filter", "X")),
      );
      expect(out.status).toBe("not_run");
      expect(out.message).toContain("denied_filter");
   });

   it("refused_surface on a model-file test is not_applicable; in a test file, not_run", async () => {
      const t = declare("#(test) expect.empty");
      expect(
         (await executeTest(t, context(), fakePort(refusal("refused_surface"))))
            .status,
      ).toBe("not_applicable");
      expect(
         (
            await executeTest(
               t,
               context({ inTestFile: true }),
               fakePort(refusal("refused_surface")),
            )
         ).status,
      ).toBe("not_run");
   });

   it("skip: skipped with its reason, and no query runs", async () => {
      const port = fakePort(rows([]));
      const out = await executeTest(
         declare('#(test) skip="flaky upstream" expect.empty'),
         context(),
         port,
      );
      expect(out).toEqual({
         status: "skipped",
         failures: 0,
         message: "flaky upstream",
         details: [],
      });
      expect(port.requests).toEqual([]);
   });

   it("xfail: a failure is xfailed, a pass is xpassed", async () => {
      const t = declare('#(test) xfail="known bug" expect.rows=[{ v=1 }]');
      const failed = await executeTest(
         t,
         context(),
         fakePort(rows([{ v: 2 }])),
      );
      expect(failed.status).toBe("xfailed");
      expect(failed.message).toContain("known bug");
      const passed = await executeTest(
         t,
         context(),
         fakePort(rows([{ v: 1 }])),
      );
      expect(passed.status).toBe("xpassed");
      expect(passed.message).toContain("stale");
   });

   it("xfail leaves a not_run alone", async () => {
      const t = declare('#(test) xfail="known bug" expect.empty');
      const out = await executeTest(
         t,
         context(),
         fakePort(refusal("denied_filter")),
      );
      expect(out.status).toBe("not_run");
   });

   it("a query reading LOCALTIMESTAMP with no now is not_run on fixtures", async () => {
      const t = declare("#(test) expect.empty");
      const sql = "SELECT 1 WHERE t >= LOCALTIMESTAMP - INTERVAL 7 DAY";
      const unpinned = await executeTest(
         t,
         context(),
         fakePort(rows([], [], sql)),
      );
      expect(unpinned.status).toBe("not_run");
      expect(unpinned.message).toContain('now="<ISO timestamp>"');
      const pinned = await executeTest(
         t,
         context({ now: "2026-03-01T09:00:00.000Z" }),
         fakePort(rows([], [], sql)),
      );
      expect(pinned.status).toBe("passed");
      const onData = await executeTest(
         t,
         context({ mode: "data" }),
         fakePort(rows([], [], sql)),
      );
      expect(onData.status).toBe("passed");
   });

   it("a query reading current_timestamp in SQL is not_run on fixtures even with now", async () => {
      const out = await executeTest(
         declare("#(test) expect.empty"),
         context({ now: "2026-03-01T09:00:00.000Z" }),
         fakePort(rows([], [], "SELECT current_timestamp")),
      );
      expect(out.status).toBe("not_run");
   });

   it("a column aliased like a clock function, or a string, does not read the clock", async () => {
      for (const sql of [
         'SELECT d AS "current_date" FROM t',
         "SELECT 'now()' AS label",
         "SELECT d AS `current_timestamp`",
      ]) {
         const out = await executeTest(
            declare("#(test) expect.empty"),
            context(),
            fakePort(rows([], [], sql)),
         );
         expect(out.status).toBe("passed");
      }
   });

   it("a #(secure) given in a run without the bypass is not run, and nothing is queried", async () => {
      const port = fakePort(rows([]));
      const out = await executeTest(
         declare('#(test) run_as="caller" givens.ROLE="analyst" expect.empty'),
         context({ secureGivens: new Set(["ROLE"]), bypass: false }),
         port,
      );
      expect(out.status).toBe("not_run");
      expect(out.reason).toBe("no_bypass");
      expect(port.requests).toEqual([]);
   });

   it('a #(secure) given: run_as="system" written is invalid; unwritten, it runs as the caller', async () => {
      const ctx = context({ secureGivens: new Set(["ROLE"]) });
      const port = fakePort(rows([]));
      const system = await executeTest(
         declare('#(test) run_as="system" givens.ROLE="analyst" expect.empty'),
         ctx,
         port,
      );
      expect(system.status).toBe("invalid");
      expect(system.message).toContain("ROLE");
      expect(port.requests).toEqual([]);
      const unwritten = await executeTest(
         declare('#(test) givens.ROLE="analyst" expect.empty'),
         ctx,
         port,
      );
      expect(unwritten.status).toBe("passed");
      expect(unwritten.runAs).toBe("caller");
      expect(port.requests[0]).toMatchObject({
         givens: { ROLE: "analyst" },
         system: false,
      });
      const caller = await executeTest(
         declare('#(test) run_as="caller" givens.ROLE="analyst" expect.empty'),
         ctx,
         port,
      );
      expect(caller.status).toBe("passed");
      expect(port.requests[1].system).toBe(false);
      // A given that is not secure leaves a system run alone.
      const plain = await executeTest(
         declare('#(test) givens.OTHER="x" expect.empty'),
         ctx,
         port,
      );
      expect(plain.runAs).toBe("system");
      expect(port.requests[2].system).toBe(true);
   });

   it("default givens are passed, and a test's own given wins", async () => {
      const port = fakePort(rows([]));
      await executeTest(
         declare('#(test) givens.A="mine" expect.empty'),
         context({ defaultGivens: { A: "default", B: "b" } }),
         port,
      );
      expect(port.requests[0].givens).toEqual({ A: "mine", B: "b" });
   });

   it("a request's givens reach a caller test, never a system test (D6)", async () => {
      const port = fakePort(rows([]));
      const ctx = context({
         defaultGivens: { B: "b" },
         requestGivens: { ROLE: "admin" },
      });
      await executeTest(declare("#(test) expect.empty"), ctx, port);
      expect(port.requests[0].system).toBe(true);
      expect(port.requests[0].givens).toEqual({ B: "b" });
      await executeTest(
         declare('#(test) run_as="caller" expect.empty'),
         ctx,
         port,
      );
      expect(port.requests[1].givens).toEqual({ B: "b", ROLE: "admin" });
   });

   it("a port that throws is not_run, not a crash", async () => {
      const out = await executeTest(
         declare("#(test) expect.empty"),
         context(),
         {
            run: async () => {
               throw new Error("boom\nstack");
            },
         },
      );
      expect(out).toMatchObject({
         status: "not_run",
         message: "the run failed: boom",
      });
   });

   it("data mode renders no row values in details", async () => {
      const t = declare(
         '#(test) on="data" expect.rows=[{ region="secret_region" v=1 }, { region="other" v=2 }]',
      );
      const out = await executeTest(
         t,
         context({ mode: "data" }),
         fakePort(
            rows(
               [
                  { region: "secret_region", v: 99 },
                  { region: "hidden_value", v: 3 },
               ],
               ["region"],
            ),
         ),
      );
      expect(out.status).toBe("failed");
      const text = out.details.join("\n");
      expect(text).not.toContain("secret_region");
      expect(text).not.toContain("hidden_value");
      expect(text).not.toContain("99");
      expect(text).toContain("v differs");

      const empty = await executeTest(
         declare('#(test) on="data" expect.empty'),
         context({ mode: "data" }),
         fakePort(rows([{ secret: "s3cr3t" }])),
      );
      expect(empty.status).toBe("failed");
      expect(empty.details).toEqual([]);
   });
});

describe("executeTest: field and source checks", () => {
   it("max_failures: at the threshold passes with a message; above it fails", async () => {
      const t = declare(
         "#(test) not_null max_failures=2",
         "dimension",
         "orders.region",
      );
      const within = await executeTest(t, context(), fakePort(failures(2)));
      expect(within.status).toBe("passed");
      expect(within.failures).toBe(2);
      expect(within.message).toContain("within max_failures=2");
      const above = await executeTest(
         t,
         context(),
         fakePort(failures(3), rows([{ region: null }])),
      );
      expect(above.status).toBe("failed");
      expect(above.failures).toBe(3);
      expect(above.message).toContain("(max_failures=2)");
   });

   it("not_null on a dimension writes a count, then the failing rows on fixtures", async () => {
      const port = fakePort(failures(1), rows([{ order_id: 4, region: null }]));
      const out = await executeTest(
         declare("#(test) not_null", "dimension", "orders.region"),
         context(),
         port,
      );
      expect(port.requests.map((r) => r.query)).toEqual([
         "run: `orders` -> { where: `region` = null; aggregate: failures is count() }",
         "run: `orders` -> { where: `region` = null; select: *; limit: 10 }",
      ]);
      expect(out.status).toBe("failed");
      expect(out.message).toBe("1 row where region is null");
      expect(out.details).toEqual(["row: order_id=4 region=null"]);
      expect(out.reproduce).toBe(port.requests[1].query);
   });

   it("not_null on data: no failing rows are fetched", async () => {
      const port = fakePort(failures(1));
      const out = await executeTest(
         declare("#(test) not_null", "dimension", "orders.region"),
         context({ mode: "data" }),
         port,
      );
      expect(out.status).toBe("failed");
      expect(port.requests).toHaveLength(1);
      expect(out.details).toEqual([]);
   });

   it("not_null on a measure aggregates it", async () => {
      const port = fakePort(rows([{ v: null }]));
      const out = await executeTest(
         declare("#(test) not_null", "measure", "orders.revenue"),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { aggregate: v is `revenue` }",
      );
      expect(out.status).toBe("failed");
   });

   it("unique on a dimension, with where=", async () => {
      const port = fakePort(failures(0));
      const out = await executeTest(
         declare(
            "#(test) unique where=\"status = 'complete'\"",
            "dimension",
            "orders.order_id",
         ),
         context(),
         port,
      );
      expect(out.status).toBe("passed");
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { where: (status = 'complete'); where: `order_id` != null; " +
            "group_by: `order_id` is `order_id`; aggregate: `rows` is count(); having: `rows` > 1 } " +
            "-> { aggregate: failures is count() }",
      );
   });

   it("a composite unique whose keys end alike, or a key named rows, groups under distinct names", async () => {
      const port = fakePort(failures(0), rows([]));
      await executeTest(
         declare(
            '#(test) unique=["billing.id", "shipping.id"]',
            "source",
            "orders",
         ),
         context(),
         port,
      );
      expect(port.requests[0].query).toContain(
         "group_by: `key_0` is `billing`.`id`, `key_1` is `shipping`.`id`; aggregate: `rows` is count()",
      );
      const named = fakePort(failures(0), rows([]));
      await executeTest(
         declare('#(test) unique=["rows"]', "source", "orders"),
         context(),
         named,
      );
      expect(named.requests[0].query).toContain(
         "group_by: `rows` is `rows`; aggregate: `rows_` is count(); having: `rows_` > 1",
      );
   });

   it("a source's composite unique groups by each field", async () => {
      const port = fakePort(failures(2), rows([]));
      const out = await executeTest(
         declare('#(test) unique=["day", "order_id"]', "source", "orders"),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { where: `day` != null; where: `order_id` != null; " +
            "group_by: `day` is `day`, `order_id` is `order_id`; aggregate: `rows` is count(); having: `rows` > 1 } " +
            "-> { aggregate: failures is count() }",
      );
      expect(out.message).toBe(
         "2 values of (day, order_id) appear more than once",
      );
   });

   it("accepted_values", async () => {
      const port = fakePort(failures(0));
      await executeTest(
         declare(
            '#(test) accepted_values=["amer", "emea"]',
            "dimension",
            "orders.region_code",
         ),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { where: `region_code` != null; where: not (`region_code` = 'amer' or `region_code` = 'emea'); aggregate: failures is count() }",
      );
   });

   it("relationships on a field joins the target", async () => {
      const port = fakePort(failures(0));
      await executeTest(
         declare(
            '#(test) relationships="customers.customer_id"',
            "dimension",
            "orders.customer_ref",
         ),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` extend { join_one: __target is `customers` on `customer_ref` = __target.`customer_id` } " +
            "-> { where: `customer_ref` != null; where: __target.`customer_id` = null; aggregate: failures is count() }",
      );
   });

   it("relationships on a source pairs its fields", async () => {
      const port = fakePort(failures(0));
      await executeTest(
         declare(
            '#(test) relationships.fields=["a", "b"] relationships.to=["other.x", "other.y"]',
            "source",
            "orders",
         ),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` extend { join_one: __target is `other` on `a` = __target.`x` and `b` = __target.`y` } " +
            "-> { where: `a` != null; where: `b` != null; where: __target.`x` = null; aggregate: failures is count() }",
      );
   });

   it("range on a dimension and on a measure", async () => {
      const dim = fakePort(failures(0));
      await executeTest(
         declare(
            "#(test) range.min=0 range.max=100",
            "dimension",
            "orders.pct",
         ),
         context(),
         dim,
      );
      expect(dim.requests[0].query).toBe(
         "run: `orders` -> { where: `pct` != null; where: (`pct` < 0 or `pct` > 100); aggregate: failures is count() }",
      );
      const measure = fakePort(rows([{ v: -5 }]));
      const out = await executeTest(
         declare("#(test) range.min=0", "measure", "orders.revenue"),
         context(),
         measure,
      );
      expect(measure.requests[0].query).toBe(
         "run: `orders` -> { aggregate: v is `revenue` }",
      );
      expect(out.status).toBe("failed");
      expect(out.message).toBe("revenue is -5, outside 0..∞");
      const onData = await executeTest(
         declare("#(test) range.min=0", "measure", "orders.revenue"),
         context({ mode: "data" }),
         fakePort(rows([{ v: -5 }])),
      );
      expect(onData.message).not.toContain("-5");
   });

   it("rows on a source", async () => {
      const port = fakePort(rows([{ n: 0 }]));
      const out = await executeTest(
         declare("#(test) rows.min=1", "source", "orders"),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { aggregate: n is count() }",
      );
      expect(out.status).toBe("failed");
      expect(out.message).toBe("orders has 0 rows; expected at least 1");
   });

   it("recency: needs now on fixtures, then compares the newest value", async () => {
      const t = declare(
         '#(test) recency.field="loaded_at" recency.max_age="24h"',
         "source",
         "orders",
      );
      const none = await executeTest(t, context(), fakePort(rows([])));
      expect(none.status).toBe("not_run");
      const port = fakePort(rows([{ newest: "2026-03-01 08:00:00" }]));
      const fresh = await executeTest(
         t,
         context({ now: "2026-03-01T09:00:00.000Z" }),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> { aggregate: newest is max(`loaded_at`) }",
      );
      expect(fresh.status).toBe("passed");
      const stale = await executeTest(
         t,
         context({ now: "2026-03-05T09:00:00.000Z" }),
         fakePort(rows([{ newest: "2026-03-01 08:00:00" }])),
      );
      expect(stale.status).toBe("failed");
      expect(stale.message).toContain("the bound is 24h");
   });

   it("use= on a source runs the view and counts its rows", async () => {
      const port = fakePort(failures(0));
      await executeTest(
         declare('#(test) use="negative_totals"', "source", "orders"),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` -> `negative_totals` -> { aggregate: failures is count() }",
      );
   });

   it("use= with where= filters the source the view reads", async () => {
      const port = fakePort(failures(0));
      await executeTest(
         declare(
            '#(test) use="negative_totals" where="active"',
            "source",
            "orders",
         ),
         context(),
         port,
      );
      expect(port.requests[0].query).toBe(
         "run: `orders` extend { where: (active) } -> `negative_totals` -> { aggregate: failures is count() }",
      );
   });

   it("rows with max_failures= shows the failure count, not the row count", async () => {
      const out = await executeTest(
         declare("#(test) rows.min=10 max_failures=1", "source", "orders"),
         context(),
         fakePort(rows([{ n: 3 }])),
      );
      expect(out.status).toBe("passed");
      expect(out.actual).toBe("1");
      const plain = await executeTest(
         declare("#(test) rows.min=10", "source", "orders"),
         context(),
         fakePort(rows([{ n: 3 }])),
      );
      expect(plain.actual).toBe("3");
   });

   it("use= on a named query runs the named query", async () => {
      const port = fakePort(failures(1), rows([{ id: 1 }]));
      const out = await executeTest(
         declare('#(test) use="bad_rows"'),
         context(),
         port,
      );
      expect(port.requests.map((r) => r.query)).toEqual([
         "run: `bad_rows` -> { aggregate: failures is count() }",
         "run: `bad_rows` -> { select: *; limit: 10 }",
      ]);
      expect(out.status).toBe("failed");
   });

   it("a refused check is not_run; refused_surface on a model file is not_applicable", async () => {
      const t = declare("#(test) unique", "dimension", "orders.id");
      expect(
         (await executeTest(t, context(), fakePort(refusal("denied_lock"))))
            .status,
      ).toBe("not_run");
      expect(
         (await executeTest(t, context(), fakePort(refusal("refused_surface"))))
            .status,
      ).toBe("not_applicable");
   });
});

describe("malloyLiteral", () => {
   it("writes Malloy literals", () => {
      expect(malloyLiteral(null)).toBe("null");
      expect(malloyLiteral(3.5)).toBe("3.5");
      expect(malloyLiteral(false)).toBe("false");
      expect(malloyLiteral('say "hi"')).toBe(`'say "hi"'`);
      expect(malloyLiteral("it's")).toBe("'it\\'s'");
      expect(malloyLiteral(-2)).toBe("-2");
      expect(malloyLiteral(new Date("2026-03-01T00:00:00Z"))).toBe(
         "@2026-03-01",
      );
      expect(malloyLiteral(new Date("2026-03-01T09:30:00Z"))).toBe(
         "@2026-03-01 09:30:00",
      );
      expect(malloyLiteral(new Date("2026-03-01T09:00:00.123Z"))).toBe(
         "@2026-03-01 09:00:00.123",
      );
   });
});

describe("renderDiff", () => {
   it("shows values on fixtures and hides them on data", () => {
      const diff = [
         { kind: "missing" as const, row: { r: "a" } },
         { kind: "extra" as const, row: { r: "b" } },
         {
            kind: "changed" as const,
            key: { r: "c" },
            cells: [{ column: "v", expected: 1, actual: 2 }],
         },
         { kind: "column" as const, column: "z" },
      ];
      expect(renderDiff(diff, "fixtures")).toEqual([
         '- expected, not returned: r="a"',
         '+ returned, not expected: r="b"',
         '~ r="c": v expected 1, got 2',
         "column z is not in the result",
      ]);
      expect(renderDiff(diff, "data")).toEqual([
         "- expected, not returned: (values hidden on data)",
         "+ returned, not expected: (values hidden on data)",
         "~ (key hidden): v differs",
         "column z is not in the result",
      ]);
   });

   it("caps at 20 lines", () => {
      const diff = Array.from({ length: 25 }, (_, i) => ({
         kind: "missing" as const,
         row: { i },
      }));
      const lines = renderDiff(diff, "fixtures");
      expect(lines).toHaveLength(21);
      expect(lines[20]).toBe("… and 5 more differences");
   });
});

describe("goldenPath", () => {
   it("keeps a golden inside its package, through symlinks too", () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "golden-"));
      const pkg = path.join(root, "pkg");
      const outside = path.join(root, "outside");
      fs.mkdirSync(path.join(pkg, "tests"), { recursive: true });
      fs.mkdirSync(outside);
      fs.writeFileSync(path.join(outside, "x.csv"), "a\n");
      fs.symlinkSync(outside, path.join(pkg, "tests", "linked"));
      try {
         expect(goldenPath(pkg, "tests/expected/a.csv")).toBe(
            path.join(pkg, "tests/expected/a.csv"),
         );
         expect(goldenPath(pkg, "../outside/x.csv")).toBeUndefined();
         expect(goldenPath(pkg, "/etc/x.csv")).toBeUndefined();
         expect(goldenPath(pkg, "tests/linked/x.csv")).toBeUndefined();
         expect(goldenPath(pkg, "tests/linked/new.csv")).toBeUndefined();
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   it("an expect.file written outside the package is the note's test-invalid, so the load refuses it", () => {
      for (const file of [
         "../elsewhere.csv",
         "tests/../../elsewhere.csv",
         "/etc/x.csv",
         "C:/x.csv",
         "..\\\\x.csv",
      ]) {
         const { tests, findings } = readTestNote(
            `#(test) expect.file="${file}"`,
            "query",
            "q",
         );
         expect([file, tests, findings.map((f) => f.code)]).toEqual([
            file,
            [],
            ["test-invalid"],
         ]);
         expect(findings[0].message).toContain("outside the package");
      }
      // Inside the package, however it is spelled, is no finding.
      expect(
         readTestNote('#(test) expect.file="tests/./x/../a.csv"', "query", "q")
            .findings,
      ).toEqual([]);
   });

   it("a golden a link inside the package leads out of did not run, with no -invalid code", async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "golden-"));
      const pkg = path.join(root, "pkg");
      const outside = path.join(root, "outside");
      fs.mkdirSync(path.join(pkg, "tests"), { recursive: true });
      fs.mkdirSync(outside);
      fs.writeFileSync(path.join(outside, "x.csv"), "a\n1\n");
      fs.symlinkSync(outside, path.join(pkg, "tests", "linked"));
      try {
         const out = await executeTest(
            declare('#(test) expect.file="tests/linked/x.csv"'),
            context({ packageDir: pkg }),
            fakePort(rows([{ a: 1 }])),
         );
         expect([out.status, out.reason]).toEqual([
            "not_run",
            "golden_outside_package",
         ]);
      } finally {
         fs.rmSync(root, { recursive: true, force: true });
      }
   });

   it("a golden that is not a CSV did not run, with no -invalid code", async () => {
      const pkg = fs.mkdtempSync(path.join(os.tmpdir(), "golden-"));
      fs.mkdirSync(path.join(pkg, "tests"));
      // An unterminated quote does not parse.
      fs.writeFileSync(path.join(pkg, "tests", "a.csv"), 'a\n"1\n');
      try {
         const out = await executeTest(
            declare('#(test) expect.file="tests/a.csv"'),
            context({ packageDir: pkg }),
            fakePort(rows([{ a: 1 }])),
         );
         expect([out.status, out.reason]).toEqual([
            "not_run",
            "golden_unreadable",
         ]);
      } finally {
         fs.rmSync(pkg, { recursive: true, force: true });
      }
   });
});
