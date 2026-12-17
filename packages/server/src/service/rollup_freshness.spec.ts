// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Freshness declarations: a rollup's `freshness.window=` and
 * `freshness.fallback=` on `#(rollup)`, read as `#@ persist` reads them; a
 * rollup over a stored base follows that base's table for anything it does
 * not write, and one over a live source takes the package default
 * (docs/freshness.md, §3.5); and one grammar on every mechanism, where a
 * malformed group fails the load with the route's own codes.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import type { Package } from "./package";
import { installSettings } from "../test_helpers/settings_env";
import { unrecordedAudit } from "./access_record";
import { QueryPrivileges } from "./model_query_request";
import { SourceRefusedError } from "../errors";
import { writePackageFiles } from "../test_helpers/temp_package";

let rootDir: string;
let envPath: string;
let restore: () => void;

beforeEach(async () => {
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "rollup-freshness-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
   restore = installSettings({
      env: {},
   }).restore;
});

afterEach(async () => {
   restore();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function load(
   model: string,
   materialization?: Record<string, unknown>,
): Promise<Package> {
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      {
         manifest: {
            name: "pkg",
            description: "fixture",
            ...(materialization ? { materialization } : {}),
         } as never,
      },
   );
   const env = await Environment.create("e", envPath, []);
   await env.addPackage("pkg");
   return env.getPackage(parsePackageName("pkg"), false);
}

/** Each planned rollup's resolved freshness, by its base's name. */
function rollupFreshness(pkg: Package): Record<string, unknown> {
   const out: Record<string, unknown> = {};
   for (const s of Object.values(pkg.getBuildPlan()?.sources ?? {})) {
      if (s.origin === "rollup" && s.preaggregate) {
         out[s.preaggregate.baseSourceName] = s.freshness;
      }
   }
   return out;
}

const HEAD = `##! experimental { persistence composite_sources }`;
const ROWS = `duckdb.sql("SELECT 1 AS amount, 'A' AS category")`;

describe("a rollup's resolved freshness", () => {
   it("reads its own declaration, field by field over the stored base it follows", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="1h" freshness.fallback="stale_ok"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"] freshness.window="15m"
  measure: total is amount.sum()
}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.fallback="live"
  measure: total is amount.sum()
}
source: inherits is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`);
      // `persisted` reads 15m over its stored base's stale_ok; `plain` (a
      // live base) its own live; `inherits` (a live base, no keys) nothing.
      // The two query-shaped bases build the same SQL, so their rollups
      // share one table, and nothing folds their freshness together any
      // more: each entry keeps its own, and the package is warned.
      expect(rollupFreshness(pkg)).toEqual({
         persisted: { window: "15m", fallback: "stale_ok" },
         plain: { fallback: "live" },
         inherits: null,
      });
      expect(
         (pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === "freshness-shared-table-mismatch",
         ),
      ).toBe(true);
   });

   it("takes the package default under a live base, never the model file", async () => {
      const pkg = await load(
         `${HEAD}
## freshness.window="48h"
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         { freshness: { fallback: "stale_ok" } },
      );
      expect(rollupFreshness(pkg)).toEqual({
         plain: { fallback: "stale_ok" },
      });
   });

   it("merges the measures of one rollup, where windows compare as durations", async () => {
      const pkg = await load(`${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.window="24h"
  measure: total is amount.sum()
  #(rollup) grain=["category"] freshness.window="1d" freshness.fallback="live"
  measure: n is count()
}
`);
      // The same duration, in either measure's spelling.
      expect(rollupFreshness(pkg)).toEqual({
         plain: {
            window: expect.stringMatching(/^(24h|1d)$/),
            fallback: "live",
         },
      });
   });
});

describe("a malformed rollup freshness fails the load", () => {
   const cases: [string, string, string][] = [
      [
         "an unknown key in the group on #(rollup)",
         `#(rollup) grain=["category"] freshness.windw="1h"`,
         "rollup-unknown-key",
      ],
      [
         "a window that is not a duration on #(rollup)",
         `#(rollup) grain=["category"] freshness.window="a day"`,
         "rollup-invalid",
      ],
      [
         "a fallback outside live, stale_ok on #(rollup)",
         `#(rollup) grain=["category"] freshness.fallback="serve_stale"`,
         "rollup-invalid",
      ],
      [
         "a group written as a value",
         `#(rollup) grain=["category"] freshness="1h"`,
         "rollup-invalid",
      ],
   ];
   for (const [what, line, code] of cases) {
      it(what, async () => {
         await expect(
            load(`${HEAD}
source: plain is ${ROWS} extend {
  ${line}
  measure: total is amount.sum()
}
`),
         ).rejects.toThrow(`[${code}]`);
      });
   }

   it("a rollup max shorter than the window another measure gives it; under its base's window only a warning", async () => {
      // The base's window is the table it follows, not its own
      // declaration: freshness-max-below-window warns (freshness v1).
      const followed = await load(`${HEAD}
#(materialize) freshness.window="24h"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"] freshness.max="1h"
  measure: total is amount.sum()
}
`);
      expect(
         (followed.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === "freshness-max-below-window",
         ),
      ).toBe(true);
      await expect(
         load(`${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.window="24h"
  measure: total is amount.sum()
  #(rollup) grain=["category"] freshness.max="1h"
  measure: n is count()
}
`),
      ).rejects.toThrow("shorter than its freshness.window=");
      // A max at or past the followed window loads.
      await load(`${HEAD}
#(materialize) freshness.window="30m"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"] freshness.max="1h"
  measure: total is amount.sum()
}
`);
   });

   it("two measures of one rollup with different windows in the two spellings", async () => {
      await expect(
         load(`${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.window="1h"
  measure: total is amount.sum()
  #(rollup) grain=["category"] freshness.window="2h"
  measure: n is count()
}
`),
      ).rejects.toThrow("[rollup-invalid]");
   });

   for (const spelling of [
      '#(rollup) grain=["category"]',
      '#(rollup) grain=["category"]',
   ]) {
      it(`two measures of one rollup with different windows (${spelling.split(" ")[0]} ${spelling.split(" ")[1]})`, async () => {
         await expect(
            load(`${HEAD}
source: plain is ${ROWS} extend {
  ${spelling} freshness.window="1h"
  measure: total is amount.sum()
  ${spelling} freshness.window="2h"
  measure: n is count()
}
`),
         ).rejects.toThrow("[rollup-invalid]");
      });
   }
});

describe("a malformed freshness value fails the load on every mechanism", () => {
   const persisted = (line: string) => `${HEAD}
${line}
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   const cases: [string, string, string][] = [
      [
         "a window that is not a duration on #@ persist",
         persisted('#@ persist freshness.window="a day"'),
         "persist-invalid",
      ],
      [
         // Every key inside `persist { … }` is an old key form.
         "a fallback outside the two on #@ persist { … }",
         persisted('#@ persist { freshness.fallback="serve_stale" }'),
         "annotation-old-key-form",
      ],
      [
         "a window that is not a duration on #(materialize)",
         `${HEAD}
#(materialize) freshness.window="1.5h"
source: m is ${ROWS} extend { dimension: big is amount > 0 }
`,
         "materialize-invalid",
      ],
      [
         "a fallback outside the two on #(materialize)",
         `${HEAD}
#(materialize) freshness.fallback="serve_stale"
source: m is ${ROWS} extend { dimension: big is amount > 0 }
`,
         "materialize-invalid",
      ],
      [
         "a window that is not a duration on #(materialize) on a view",
         `${HEAD}
source: v is ${ROWS} extend {
  #(materialize) freshness.window="soon"
  view: by_category is { group_by: category; aggregate: total is amount.sum() }
}
`,
         "materialize-view-invalid",
      ],
      [
         "a fallback outside the two on #(materialize) on a named query",
         `${HEAD}
source: q is ${ROWS}
#(materialize) freshness.fallback="later"
query: by_category is q -> { group_by: category; aggregate: total is amount.sum() }
`,
         "materialize-query-invalid",
      ],
   ];
   for (const [what, model, code] of cases) {
      it(what, async () => {
         await expect(load(model)).rejects.toThrow(`[${code}]`);
      });
   }

   it("loads a well-formed window and fallback on every mechanism", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="90s" freshness.fallback="stale_ok"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#(materialize) freshness.window="2w" freshness.fallback="live"
source: m is ${ROWS} extend { dimension: big is amount > 0 }
`);
      expect(
         Object.values(pkg.getBuildPlan()?.sources ?? {})
            .map((s) => s.freshness)
            .filter(Boolean),
      ).toHaveLength(2);
   });
});

describe('the retired freshness.fallback="fail" fails the load wherever it is written', () => {
   const RETIRED =
      '`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "refuse"';
   const persisted = (line: string) => `${HEAD}
${line}
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   const cases: [string, string, string][] = [
      [
         "#@ persist",
         persisted('#@ persist freshness.fallback="fail"'),
         "persist-invalid",
      ],
      [
         "#(materialize)",
         `${HEAD}
#(materialize) freshness.window="1h" freshness.fallback="fail"
source: m is ${ROWS} extend { dimension: big is amount > 0 }
`,
         "materialize-invalid",
      ],
      [
         "#(rollup)",
         `${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.fallback="fail"
  measure: total is amount.sum()
}
`,
         "rollup-invalid",
      ],
      [
         "#@ persist on a view",
         `${HEAD}
source: v is ${ROWS} extend {
  #@ persist freshness.fallback="fail"
  view: by_category is { group_by: category; aggregate: total is amount.sum() }
}
`,
         "persist-invalid",
      ],
      [
         "#@ persist on a named query",
         `${HEAD}
source: q is ${ROWS}
#@ persist freshness.fallback="fail"
query: by_category is q -> { group_by: category; aggregate: total is amount.sum() }
`,
         "persist-invalid",
      ],
      [
         "a source served through its persisted base, as #@ freshness",
         `${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.fallback="fail"
source: ext is daily extend { dimension: z is 1 }
`,
         "persist-invalid",
      ],
   ];
   for (const [where, model, code] of cases) {
      it(`on ${where}, with [${code}]`, async () => {
         const loaded = load(model);
         await expect(loaded).rejects.toThrow(`[${code}]`);
         await expect(loaded).rejects.toThrow(RETIRED);
      });
   }

   it("in publisher.json's materialization.freshness", async () => {
      await expect(
         load(
            `${HEAD}
#@ persist
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
            { freshness: { window: "1h", fallback: "fail" } },
         ),
      ).rejects.toThrow(RETIRED);
   });

   it("leaves live, refuse and the retired stale_ok loading in every place", async () => {
      for (const fallback of ["live", "refuse", "stale_ok"] as const) {
         const pkg = await load(
            `${HEAD}
## materialization.freshness.fallback="${fallback}"
#(materialize) freshness.fallback="${fallback}"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#(materialize) freshness.fallback="${fallback}"
source: m is ${ROWS} extend {
  dimension: big is amount > 0
  #(rollup) grain=["category"] freshness.fallback="${fallback}"
  measure: total is amount.sum()
}
`,
            { freshness: { window: "1h", fallback } },
         );
         const fallbacks = Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
            (s) => s.freshness?.fallback,
         );
         expect(fallbacks.length).toBeGreaterThanOrEqual(3);
         expect(new Set(fallbacks)).toEqual(new Set([fallback]));
      }
   });
});

describe("any other freshness.fallback value fails the load in the places that once dropped it", () => {
   const BOGUS = "has a freshness.fallback= that is not one of live, refuse";
   const cases: [string, string, string][] = [
      [
         "a source served through its persisted base, as #@ freshness",
         `${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.fallback="bogus"
source: ext is daily extend { dimension: z is 1 }
`,
         "persist-invalid",
      ],
   ];
   for (const [where, model, code] of cases) {
      it(`on ${where}, with [${code}]`, async () => {
         const loaded = load(model);
         await expect(loaded).rejects.toThrow(`[${code}]`);
         await expect(loaded).rejects.toThrow(BOGUS);
      });
   }

   it("in publisher.json's materialization.freshness", async () => {
      await expect(
         load(
            `${HEAD}
#@ persist
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
            { freshness: { window: "1h", fallback: "bogus" } },
         ),
      ).rejects.toThrow(BOGUS);
   });

   it("still folds a served-through source's own fallback into its base's table for one release, and warns", async () => {
      const pkg = await load(`${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.fallback="refuse"
source: ext is daily extend { dimension: z is 1 }
`);
      const daily = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "daily",
      );
      // Its own refuse still folds in (the strictest), and is reported.
      expect(daily?.freshness).toEqual({ window: "1h", fallback: "refuse" });
      expect(
         (pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === "freshness-key-on-follower",
         ),
      ).toBe(true);
   });
});

describe("an invalid freshness.window fails the load in the places that once dropped it", () => {
   const WINDOW = "has a freshness.window= that is not a positive duration";
   const cases: [string, string, string][] = [
      [
         "a source served through its persisted base, as #@ freshness",
         `${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.window="soon"
source: ext is daily extend { dimension: z is 1 }
`,
         "persist-invalid",
      ],
   ];
   for (const [where, model, code] of cases) {
      it(`on ${where}, with [${code}]`, async () => {
         const loaded = load(model);
         await expect(loaded).rejects.toThrow(`[${code}]`);
         await expect(loaded).rejects.toThrow(WINDOW);
      });
   }

   it("in publisher.json's materialization.freshness", async () => {
      await expect(
         load(
            `${HEAD}
#@ persist
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
            { freshness: { window: "1.5h" } },
         ),
      ).rejects.toThrow(WINDOW);
   });

   it("leaves a valid window loading in every place", async () => {
      const pkg = await load(
         `${HEAD}
## materialization.freshness.window="12h"
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.window="30m"
source: ext is daily extend { dimension: z is 1 }
`,
         { freshness: { window: "24h" } },
      );
      const daily = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "daily",
      );
      // The extension's 30m still folds in for one release; the model
      // file's 12h is not read.
      expect(daily?.freshness?.window).toBe("30m");
   });

   it("reports, but no longer fails on, an invalid model-file ## freshness", async () => {
      const pkg = await load(`${HEAD}
## freshness.window="a day"
#(materialize)
source: m is ${ROWS} extend { dimension: big is amount > 0 }
`);
      expect(
         (pkg.getPackageMetadata().warnings ?? []).some(
            (w) => w.code === "freshness-key-unknown",
         ),
      ).toBe(true);
   });
});

describe('the retired freshness.fallback="stale_ok" (inputs PR 2b, I8)', () => {
   it("still loads, read as refuse, with the load warning freshness-stale-ok-retired naming the fix", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="1h" freshness.fallback="stale_ok"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`);
      const daily = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "daily",
      );
      // Read as refuse: its table is the only answer past the bound.
      expect(daily?.neverLive).toBe(true);
      const warning = pkg
         .annotationFindingWarnings()
         .find((w) => w.code === "freshness-stale-ok-retired");
      expect(warning?.message).toContain('freshness.fallback="refuse"');
   });

   it("warns for publisher.json's materialization.freshness too, and not for refuse", async () => {
      const retired = await load(
         `${HEAD}
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { freshness: { window: "1h", fallback: "stale_ok" } },
      );
      expect(
         retired
            .annotationFindingWarnings()
            .some((w) => w.code === "freshness-stale-ok-retired"),
      ).toBe(true);
      const refuse = await load(`${HEAD}
#(materialize) freshness.window="1h" freshness.fallback="refuse"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`);
      expect(
         refuse
            .annotationFindingWarnings()
            .some((w) => w.code === "freshness-stale-ok-retired"),
      ).toBe(false);
      const daily = Object.values(refuse.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "daily",
      );
      expect(daily?.neverLive).toBe(true);
   });

   it("plans freshness.max on the declaration as the entry's freshnessMaxSeconds, and refuses one shorter than its window", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="1h" freshness.max="6h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`);
      const daily = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
         (s) => s.name === "daily",
      );
      expect(daily?.freshnessMaxSeconds).toBe(21_600);
      expect(daily?.freshness).toEqual({ window: "1h" });
      await expect(
         load(`${HEAD}
#(materialize) freshness.window="6h" freshness.max="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`),
      ).rejects.toThrow("shorter than its freshness.window=");
   });
});

describe('freshness.fallback="refuse" before its first build (inputs PR 2b, I8)', () => {
   it("refuses the source, 409 SOURCE_REFUSED, rather than answering live; a live source on the same model answers", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="1h" freshness.fallback="refuse"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
source: plain is ${ROWS}
`);
      const run = (query: string) =>
         pkg
            .getModel("model.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            );
      const refused = await run(
         "run: daily -> { group_by: category; aggregate: t is total.sum() }",
      ).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect((refused as SourceRefusedError).finding.code).toBe(
         "load-table-unbuilt",
      );
      const answered = await run("run: plain -> { aggregate: n is count() }");
      expect(answered.compactResult).toBeDefined();
      // Visible beside the 409: its serve verdict says it awaits a build
      // and is refused until then.
      const verdict = pkg
         .materialization()
         .serveVerdicts()
         .find((v) => "sourceName" in v && v.sourceName === "daily");
      expect(verdict).toMatchObject({ verdict: "awaiting_build" });
      expect(verdict?.message).toContain("load-table-unbuilt");
   });
});

describe('freshness.fallback="refuse" on a rollup, persisted view and named query before their first build (inputs PR 2b, I8)', () => {
   const MODEL = `${HEAD}
source: orders is ${ROWS} extend {
   #(rollup) grain=["category"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()

   #(materialize) freshness.window="1h" freshness.fallback="refuse"
   view: by_cat is { group_by: category; aggregate: total }
}

#(materialize) freshness.window="1h" freshness.fallback="refuse"
query: q1 is orders -> { group_by: category; aggregate: total }
`;
   const outcome = async (pkg: Package, query: string) =>
      pkg
         .getModel("model.malloy")!
         .runQuery(
            unrecordedAudit(),
            { query } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         )
         .then(
            () => "answered",
            (e: unknown) =>
               e instanceof SourceRefusedError ? e.finding.code : String(e),
         );

   it("refuses each covered query with load-table-unbuilt, never live, and answers a query none covers", async () => {
      const pkg = await load(MODEL);
      expect(
         await outcome(
            pkg,
            "run: orders -> { group_by: category; aggregate: total }",
         ),
      ).toBe("load-table-unbuilt");
      expect(await outcome(pkg, "run: orders -> by_cat")).toBe(
         "load-table-unbuilt",
      );
      expect(await outcome(pkg, "run: q1")).toBe("load-table-unbuilt");
      // Grouped by a dimension outside the rollup's grain, and no view or
      // query called: none covers it, and the base answers live.
      expect(
         await outcome(
            pkg,
            "run: orders -> { group_by: amount; aggregate: total }",
         ),
      ).toBe("answered");
   });

   it("answers from the base a query that leaves out the unbuilt rollup's fan-out dimension", async () => {
      const pkg = await load(`${HEAD}
source: items is duckdb.sql("SELECT 1 AS item_id, 10 AS order_id, 'k' AS kind") extend {
   primary_key: item_id
}
source: orders is duckdb.sql("SELECT 10 AS order_id, 'A' AS category, 5 AS amount") extend {
   primary_key: order_id
   join_many: items on items.order_id = order_id
   #(rollup) grain=["category", "items.kind"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()
}
`);
      // Without `items.kind` the rollup would count each order once per
      // kind: it does not cover the query, so the base answers.
      expect(
         await outcome(
            pkg,
            "run: orders -> { group_by: category; aggregate: total }",
         ),
      ).toBe("answered");
      expect(
         await outcome(
            pkg,
            "run: orders -> { group_by: category, items.kind; aggregate: total }",
         ),
      ).toBe("load-table-unbuilt");
   });

   it("answers from the base a query the unbuilt rollup does not cover, though it names only its grain", async () => {
      const pkg = await load(`${HEAD}
source: orders is ${ROWS} extend {
   #(rollup) grain=["category"] freshness.window="1h" freshness.fallback="refuse"
   measure: total is amount.sum()
}
`);
      // A `select:` reads the source's rows, which no rollup keeps.
      expect(await outcome(pkg, "run: orders -> { select: category }")).toBe(
         "answered",
      );
      // A covered query is still refused.
      expect(
         await outcome(
            pkg,
            "run: orders -> { group_by: category; aggregate: total }",
         ),
      ).toBe("load-table-unbuilt");
   });
});
