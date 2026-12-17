// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Freshness v1, declaration and checks (docs/freshness.md, §3): how a
 * table's freshness resolves (its own declaration, else the package
 * default, nothing else), what rollups, indexes and extensions follow, and
 * the nine checks, each a package warning for one release. Each check has
 * a case that fires and a case that does not.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { CronEvaluator } from "./materialization/run/cron_evaluator";
import { scheduleGapSeconds } from "./materialization/package_warnings";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
import type { Package } from "./package";
import { installSettings } from "../test_helpers/settings_env";
import { writePackageFiles } from "../test_helpers/temp_package";

let rootDir: string;
let envPath: string;
let restore: () => void;
let seq = 0;
/** The last {@link load}'s environment and package name. */
let loaded: { env: Environment; name: string } | undefined;

beforeEach(async () => {
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "freshness-v1-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
   restore = installSettings({ env: {} }).restore;
});

afterEach(async () => {
   restore();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function load(
   model: string | Record<string, string>,
   materialization?: Record<string, unknown>,
): Promise<Package> {
   const name = `pkg${seq++}`;
   writePackageFiles(
      path.join(envPath, name),
      typeof model === "string" ? { "model.malloy": model } : model,
      {
         manifest: {
            name,
            description: "fixture",
            ...(materialization ? { materialization } : {}),
         } as never,
      },
   );
   const env = await Environment.create("e", envPath, []);
   await env.addPackage(name);
   loaded = { env, name };
   return env.getPackage(parsePackageName(name), false);
}

type Warning = NonNullable<
   ReturnType<Package["getPackageMetadata"]>["warnings"]
>[number];

function warnings(pkg: Package, code: string): Warning[] {
   return (pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === code,
   );
}

/** The raw findings, with whether each fails the load once enforced. */
function findings(pkg: Package, code: string) {
   const mz = (
      pkg as unknown as {
         mz: {
            freshnessCheckFindings(): {
               code: string;
               subject?: string;
               enforceable: boolean;
            }[];
         };
      }
   ).mz;
   return mz.freshnessCheckFindings().filter((f) => f.code === code);
}

function entry(pkg: Package, name: string) {
   return Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) => s.name === name,
   );
}

function rollupOf(pkg: Package, base: string) {
   return Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) => s.origin === "rollup" && s.preaggregate?.baseSourceName === base,
   );
}

const HEAD = `##! experimental { persistence composite_sources }`;
const ROWS = `duckdb.sql("SELECT 1 AS amount, 'A' AS category")`;
const OTHER = `duckdb.sql("SELECT 2 AS amount, 'B' AS category")`;

const SCHEDULE_WITH_WINDOW = "freshness-schedule-with-window";
const READER_FRESHER = "freshness-reader-fresher-than-input";
const KEY_ON_FOLLOWER = "freshness-key-on-follower";
const SHARED_MISMATCH = "freshness-shared-table-mismatch";
const MAX_BELOW_WINDOW = "freshness-max-below-window";
const FALLBACK_NOT_ALLOWED = "freshness-fallback-not-allowed";
const MATERIALIZATION_KEY_UNKNOWN = "materialization-key-unknown";
const FRESHNESS_KEY_UNKNOWN = "freshness-key-unknown";
const MAX_BELOW_GAP = "freshness-max-below-schedule-gap";

describe("resolution: own declaration, else the package default", () => {
   it("does not read the model file's ## freshness, and says so", async () => {
      const pkg = await load(`${HEAD}
## freshness.window="48h"
## materialization.freshness.fallback="refuse"
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`);
      expect(entry(pkg, "daily")?.freshness ?? null).toBeNull();
      const told = warnings(pkg, FRESHNESS_KEY_UNKNOWN);
      expect(told.map((w) => w.message).join("\n")).toContain(
         "## freshness is no longer read",
      );
      expect(told.map((w) => w.message).join("\n")).toContain(
         "## materialization.freshness is no longer read",
      );
   });

   it("takes the package default under no declaration of its own", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#(materialize) freshness.window="1h"
source: hourly is ${OTHER} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { freshness: { window: "24h", fallback: "refuse" } },
      );
      expect(entry(pkg, "daily")?.freshness).toEqual({
         window: "24h",
         fallback: "refuse",
      });
      expect(entry(pkg, "hourly")?.freshness).toEqual({
         window: "1h",
         fallback: "refuse",
      });
   });

   it("folds an extension's own keys into the table it follows for one release, and warns", async () => {
      const pkg = await load(`${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.window="30m" freshness.fallback="refuse"
source: ext is daily extend { dimension: z is 1 }
`);
      // The one release of grace: the extension's 30m and refuse still fold
      // into its base's table, and freshness-key-on-follower warns. From
      // the next release the warning fails the load.
      expect(entry(pkg, "daily")?.freshness).toEqual({
         window: "30m",
         fallback: "refuse",
      });
      expect(entry(pkg, "ext")).toBeUndefined();
      const [w] = warnings(pkg, KEY_ON_FOLLOWER);
      expect(w?.subject).toBe("ext");
      expect(w?.message).toContain('served from the stored table of "daily"');
   });

   it("fills a key the extension does not write from its base's own declaration before the package default, as 0.25.0 did", async () => {
      // Base 24h, extension fallback=refuse, package 1h: the fold's window
      // is the base's 24h, never the package's 1h (which would rebuild the
      // table 24 times as often).
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.window="24h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.fallback="refuse"
source: ext is daily extend { dimension: z is 1 }
`,
         { freshness: { window: "1h" } },
      );
      expect(entry(pkg, "daily")?.freshness).toEqual({
         window: "24h",
         fallback: "refuse",
      });
   });

   it("does not fold the freshness of sources sharing one table: each keeps its own", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="1h"
source: a is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#(materialize) freshness.window="24h"
source: b is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`);
      // Before v1 both carried the narrowest, 1h.
      expect(entry(pkg, "a")?.freshness).toEqual({ window: "1h" });
      expect(entry(pkg, "b")?.freshness).toEqual({ window: "24h" });
   });
});

describe("rollups: follow a stored base, else own, else the package default", () => {
   it("a rollup over a stored base follows its table", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="6h" freshness.max="9h" freshness.fallback="refuse"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`);
      const rollup = rollupOf(pkg, "persisted");
      expect(rollup?.freshness).toEqual({ window: "6h", fallback: "refuse" });
      expect(rollup?.freshnessMaxSeconds).toBe(9 * 3600);
      expect(warnings(pkg, KEY_ON_FOLLOWER)).toEqual([]);
   });

   it("a rollup over a stored base that writes a key is warned (and its key still read this release)", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="6h"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"] freshness.window="1h"
  measure: total is amount.sum()
}
`);
      expect(rollupOf(pkg, "persisted")?.freshness).toEqual({ window: "1h" });
      const [w] = warnings(pkg, KEY_ON_FOLLOWER);
      expect(w?.message).toContain('freshness.window="1h"');
      expect(w?.message).toContain('its base "persisted" has a stored table');
   });

   it("a rollup declared on an extension of a stored source follows that source's table", async () => {
      // `e` has no table of its own: it is served through p's, which the
      // rollup is built from and follows, never the package default.
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.window="1h"
source: p is ${ROWS} -> { select: * }
source: e is p extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         { freshness: { window: "24h" } },
      );
      expect(rollupOf(pkg, "e")?.freshness).toEqual({ window: "1h" });
      expect(warnings(pkg, READER_FRESHER)).toEqual([]);
      // A key it writes is a follower's key, and p's table is the one it
      // follows, never an input it is fresher than.
      const keyed = await load(`${HEAD}
#(materialize) freshness.window="1h"
source: p is ${ROWS} -> { select: * }
source: e is p extend {
  #(rollup) grain=["category"] freshness.window="30m"
  measure: total is amount.sum()
}
`);
      expect(warnings(keyed, KEY_ON_FOLLOWER)).toHaveLength(1);
      expect(warnings(keyed, READER_FRESHER)).toEqual([]);
   });

   it("a rollup over a live source takes its own keys, else the package default", async () => {
      const own = await load(
         `${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"] freshness.window="1h"
  measure: total is amount.sum()
}
`,
         { freshness: { window: "24h" } },
      );
      expect(rollupOf(own, "plain")?.freshness).toEqual({ window: "1h" });
      expect(warnings(own, KEY_ON_FOLLOWER)).toEqual([]);
      const pkgDefault = await load(
         `${HEAD}
source: plain is ${ROWS} extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         { freshness: { window: "24h" } },
      );
      expect(rollupOf(pkgDefault, "plain")?.freshness).toEqual({
         window: "24h",
      });
   });

   it("a rollup no longer takes its base's #(materialize) keys when the base is live", async () => {
      // `inherits` declares no #(materialize), so it is live: its rollup
      // has no freshness at all, where before v1 a model-file layer could
      // give it one.
      const pkg = await load(`${HEAD}
## freshness.window="48h"
source: inherits is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`);
      expect(rollupOf(pkg, "inherits")?.freshness ?? null).toBeNull();
   });
});

describe("check 1: a schedule with any window", () => {
   const MODEL = `${HEAD}
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   it("warns on the package default window", async () => {
      const pkg = await load(MODEL, {
         scope: "version",
         schedule: "0 2 * * *",
         freshness: { window: "24h" },
      });
      const [w] = warnings(pkg, SCHEDULE_WITH_WINDOW);
      expect(w?.message).toContain("materialization.freshness.window");
   });

   it("warns on a table's own window, naming it", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { scope: "version", schedule: "0 2 * * *" },
      );
      const [w] = warnings(pkg, SCHEDULE_WITH_WINDOW);
      expect(w?.subject).toBe("daily");
   });

   it("warns on an index's window", async () => {
      const pkg = await load(
         `${HEAD}
source: plain is ${ROWS} extend {
  #(index) freshness.window="1h"
  dimension: cat is category
}
`,
         { scope: "version", schedule: "0 2 * * *" },
      );
      const [w] = warnings(pkg, SCHEDULE_WITH_WINDOW);
      expect(w?.message).toContain('#(index) on "plain.cat"');
   });

   it("allows a schedule beside a fallback, and a window with no schedule", async () => {
      const fallback = await load(MODEL, {
         scope: "version",
         schedule: "0 2 * * *",
         freshness: { fallback: "refuse" },
      });
      expect(warnings(fallback, SCHEDULE_WITH_WINDOW)).toEqual([]);
      expect(fallback.persistencePolicyWarnings()).toEqual([]);
      const window = await load(MODEL, { freshness: { window: "24h" } });
      expect(warnings(window, SCHEDULE_WITH_WINDOW)).toEqual([]);
   });
});

describe("check 2: a reader fresher than its input", () => {
   const chain = (reader: string, input: string) => `${HEAD}
#(materialize)${input}
source: base is ${ROWS} -> { select: * }
#(materialize)${reader}
source: reader is base extend { dimension: big is amount > 0 }
`;
   const w = (window: string) =>
      window ? ` freshness.window="${window}"` : "";

   it("warns on 1h over 24h, naming both tables and the two fixes", async () => {
      const pkg = await load(chain(w("1h"), w("24h")));
      const [found] = warnings(pkg, READER_FRESHER);
      expect(found?.subject).toBe("reader");
      expect(found?.message).toContain('"base"');
      expect(found?.message).toContain('"reader"');
      expect(found?.message).toContain("Tighten");
      expect(found?.message).toContain("loosen");
   });

   it("marks a direct link certain (it fails the load once enforced: R1)", async () => {
      const pkg = await load(chain(w("1h"), w("24h")));
      expect(findings(pkg, READER_FRESHER)).toEqual([
         expect.objectContaining({ subject: "reader", enforceable: true }),
      ]);
   });

   it("warns on 1h over none", async () => {
      const pkg = await load(chain(w("1h"), ""));
      expect(warnings(pkg, READER_FRESHER)).toHaveLength(1);
   });

   it("loads 24h over 1h, 1h over 1h, 24h over 1d and none over 1h", async () => {
      for (const [reader, input] of [
         ["24h", "1h"],
         ["1h", "1h"],
         ["24h", "1d"],
         ["", "1h"],
      ]) {
         const pkg = await load(chain(w(reader), w(input)));
         expect(warnings(pkg, READER_FRESHER)).toEqual([]);
      }
   });

   it("does not fire on a #(materialize) query over a stored source, which the plan records no edge to the base's table for", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="24h"
source: base is ${ROWS} -> { select: * }
#(materialize) freshness.window="1h"
source: reader is base -> { group_by: category; aggregate: total is amount.sum() }
`);
      // The reader is planned, not refused, and its build records no edge
      // to base: the checks read links off the plan's edges, so none fires.
      const plan = pkg.getBuildPlan();
      const reader = Object.entries(plan?.sources ?? {}).find(
         ([, s]) => s.name === "reader",
      );
      expect(reader).toBeDefined();
      expect(
         Object.values(plan?.refusedSources ?? {}).map((s) => s.name),
      ).not.toContain("reader");
      const node = plan?.graphs
         ?.flatMap((g) => g.nodes.flat())
         .find((n) => n.sourceID === reader![0]);
      expect(node).toBeDefined();
      expect(node?.dependsOn ?? []).toEqual([]);
      expect(warnings(pkg, READER_FRESHER)).toEqual([]);
   });

   it("warns through a persisted view and a named query", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="24h"
source: base is ${ROWS} -> { select: * } extend {
  #(materialize) freshness.window="1h"
  view: by_category is { group_by: category; aggregate: total is amount.sum() }
}
#(materialize) freshness.window="1h"
query: q is base -> { group_by: category; aggregate: n is count() }
`);
      expect(warnings(pkg, READER_FRESHER)).toHaveLength(2);
      // A link through a view or a named query is structural: it stays a
      // warning when the certain ones fail the load (R1).
      expect(findings(pkg, READER_FRESHER).map((f) => f.enforceable)).toEqual([
         false,
         false,
      ]);
   });

   it("records no link for a rollup's join to a stored table: its build reads only its base's table", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="24h"
source: dim is ${OTHER} -> { select: * }
#(materialize) freshness.window="1h"
source: base is ${ROWS} -> { select: * } extend {
  join_one: dim on category = dim.category
  #(rollup) grain=["category"]
  measure: other_total is dim.amount.sum()
}
`);
      // The rollup is planned, over its stored base. The plan's edge for it
      // is that base alone, which it follows; a join edge, were the plan to
      // record one, would be an uncertain link (`certain: false`,
      // freshness_checks.spec.ts).
      expect(rollupOf(pkg, "base")?.freshness).toEqual({ window: "1h" });
      expect(findings(pkg, READER_FRESHER)).toEqual([]);
   });

   it("does not fire through a reference join or an inlined join", async () => {
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="24h"
source: dim is ${OTHER} -> { select: * }
#(materialize) freshness.window="1h"
source: by_ref is ${ROWS} extend {
  join_one: dim on category = dim.category
  dimension: other_amount is dim.amount
}
#(materialize) freshness.window="1h" inline=["dim"]
source: by_inline is ${ROWS} extend {
  join_one: dim on category = dim.category
  dimension: other_amount is dim.amount
}
`);
      expect(warnings(pkg, READER_FRESHER)).toEqual([]);
   });
});

describe("check 3: a freshness key on a follower", () => {
   it("warns on an index over a stored source, not over a live one", async () => {
      const stored = await load(`${HEAD}
#(materialize) freshness.window="6h"
source: persisted is ${ROWS} -> { select: * } extend {
  #(index) freshness.window="1h"
  dimension: cat is category
}
`);
      const [w] = warnings(stored, KEY_ON_FOLLOWER);
      expect(w?.message).toContain('#(index) on "persisted.cat"');
      const live = await load(`${HEAD}
source: plain is ${ROWS} extend {
  #(index) freshness.window="1h"
  dimension: cat is category
}
`);
      expect(warnings(live, KEY_ON_FOLLOWER)).toEqual([]);
   });

   it("warns the extension that writes a key, not one that extends it and writes none", async () => {
      const pkg = await load(`${HEAD}
#@ persist
source: p is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#@ freshness.window="1h"
source: e is p extend { dimension: z is 1 }
source: r is e extend { dimension: y is 2 }
`);
      expect(warnings(pkg, KEY_ON_FOLLOWER).map((w) => w.subject)).toEqual([
         "e",
      ]);
   });

   it("warns an index on an extension a model imports from a dot directory", async () => {
      // No model list holds `.shared/b.malloy`; the planner records `e`
      // there, as the file that declares it.
      const pkg = await load({
         "base.malloy": `${HEAD}
#(materialize) freshness.window="6h"
source: p is ${ROWS} -> { select: * }
`,
         ".shared/b.malloy": `${HEAD}
import "../base.malloy"
source: e is p extend {
  #(index) freshness.window="1h"
  dimension: cat is category
}
`,
         "m.malloy": `${HEAD}
import ".shared/b.malloy"
source: m is e extend { dimension: q is 1 }
`,
      });
      const [w] = warnings(pkg, KEY_ON_FOLLOWER);
      expect(w?.message).toContain('#(index) on "e.cat"');
   });

   it("does not warn an extension that writes no key", async () => {
      const pkg = await load(`${HEAD}
#@ persist freshness.window="1h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
source: ext is daily extend { dimension: z is 1 }
`);
      expect(warnings(pkg, KEY_ON_FOLLOWER)).toEqual([]);
   });
});

describe("check 4: one table, one freshness", () => {
   const two = (a: string, b: string) => `${HEAD}
#(materialize) freshness.window="${a}"
source: a is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
#(materialize) freshness.window="${b}"
source: b is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   it("warns when sources sharing a table resolve differently", async () => {
      const pkg = await load(two("1h", "24h"));
      const [w] = warnings(pkg, SHARED_MISMATCH);
      expect(w?.message).toContain('"a"');
      expect(w?.message).toContain('"b"');
   });

   it("compares after resolution: 24h equals 1d", async () => {
      const pkg = await load(two("24h", "1d"));
      expect(warnings(pkg, SHARED_MISMATCH)).toEqual([]);
   });
});

describe("check 5: freshness.max below the resolved window", () => {
   it("warns on a max under the package default window", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="2h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { freshness: { window: "24h" } },
      );
      const [w] = warnings(pkg, MAX_BELOW_WINDOW);
      expect(w?.message).toContain("package default window");
   });

   it("warns a rollup's own window over the max of the stored table it follows", async () => {
      // 6h/9h on the base; the rollup writes 12h and no max, so it is held
      // to a 12h window and the base's 9h bound: a pair no one declaration
      // wrote, so no route's own check saw it.
      const pkg = await load(`${HEAD}
#(materialize) freshness.window="6h" freshness.max="9h"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"] freshness.window="12h"
  measure: total is amount.sum()
}
`);
      const [w] = warnings(pkg, MAX_BELOW_WINDOW);
      expect(w?.message).toContain('freshness.window="12h"');
      expect(w?.message).toContain("(9h)");
      // Its key on a follower is still its own warning.
      expect(warnings(pkg, KEY_ON_FOLLOWER)).toHaveLength(1);
   });

   it("reports a stored base's max once: a rollup that follows it and declares nothing is not warned again", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="2h"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         { freshness: { window: "24h" } },
      );
      // The rollup is held to the same 24h window and 2h bound, which it
      // takes from its base and does not declare.
      expect(rollupOf(pkg, "persisted")?.freshnessMaxSeconds).toBe(2 * 3600);
      const found = warnings(pkg, MAX_BELOW_WINDOW);
      expect(found).toHaveLength(1);
      expect(found[0]?.subject).toBe("persisted");
   });

   it("does not warn a max at or above the default", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="48h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { freshness: { window: "24h" } },
      );
      expect(warnings(pkg, MAX_BELOW_WINDOW)).toEqual([]);
   });
});

describe("checks 6 and 8 on #(index): fallback and refresh", () => {
   it("warns freshness.fallback and refresh on a live-source index", async () => {
      const pkg = await load(`${HEAD}
source: plain is ${ROWS} extend {
  #(index) freshness.fallback="live" refresh="full"
  dimension: cat is category
}
`);
      expect(warnings(pkg, FALLBACK_NOT_ALLOWED)).toHaveLength(1);
      expect(warnings(pkg, FRESHNESS_KEY_UNKNOWN)[0]?.message).toContain(
         'refresh="full"',
      );
   });

   it("does not warn a window on a live-source index", async () => {
      const pkg = await load(`${HEAD}
source: plain is ${ROWS} extend {
  #(index) freshness.window="1h"
  dimension: cat is category
}
`);
      expect(warnings(pkg, FALLBACK_NOT_ALLOWED)).toEqual([]);
      expect(warnings(pkg, FRESHNESS_KEY_UNKNOWN)).toEqual([]);
   });
});

describe("checks 7 and 8 on publisher.json", () => {
   const MODEL = `${HEAD}
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   it("warns an unknown key under materialization, and freshness.max with its own message", async () => {
      const pkg = await load(MODEL, {
         cadence: "daily",
         freshness: { window: "24h", max: "48h", check: "select 1" },
      });
      const keys = warnings(pkg, MATERIALIZATION_KEY_UNKNOWN).map(
         (w) => w.message,
      );
      expect(keys.some((m) => m.includes('"materialization.cadence"'))).toBe(
         true,
      );
      expect(
         keys.some(
            (m) =>
               m.includes('"materialization.freshness.max"') &&
               m.includes("#(materialize) freshness.max"),
         ),
      ).toBe(true);
      const [check] = warnings(pkg, FRESHNESS_KEY_UNKNOWN);
      expect(check?.message).toContain('"materialization.freshness.check"');
   });

   it("does not warn the keys it reads, the deprecated queryMetadata included", async () => {
      const pkg = await load(MODEL, {
         scope: "version",
         freshness: { window: "24h", fallback: "live" },
         queryMetadata: { team: "core" },
      });
      expect(warnings(pkg, MATERIALIZATION_KEY_UNKNOWN)).toEqual([]);
      expect(warnings(pkg, FRESHNESS_KEY_UNKNOWN)).toEqual([]);
   });
});

describe("check 9: freshness.max under a schedule's gap", () => {
   const MODEL = (max: string) => `${HEAD}
#(materialize) freshness.max="${max}"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`;
   it("warns a max shorter than the longest gap between firings", async () => {
      const pkg = await load(MODEL("1d"), {
         scope: "version",
         schedule: "0 0 * * 0",
      });
      const [w] = warnings(pkg, MAX_BELOW_GAP);
      expect(w?.message).toContain("1w");
   });

   it("does not warn a max at least the gap", async () => {
      const pkg = await load(MODEL("8d"), {
         scope: "version",
         schedule: "0 0 * * 0",
      });
      expect(warnings(pkg, MAX_BELOW_GAP)).toEqual([]);
   });

   it("reports a stored base's max once: a rollup that follows it and declares nothing is not warned again", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="1d"
source: persisted is ${ROWS} -> { select: * } extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`,
         { scope: "version", schedule: "0 0 * * 0" },
      );
      expect(rollupOf(pkg, "persisted")?.freshnessMaxSeconds).toBe(86_400);
      const found = warnings(pkg, MAX_BELOW_GAP);
      expect(found).toHaveLength(1);
      expect(found[0]?.subject).toBe("persisted");
   });

   it("warns a max shorter than the gap of a schedule that fires more than once a day", async () => {
      const pkg = await load(MODEL("30m"), {
         scope: "version",
         schedule: "0 * * * *",
      });
      const [w] = warnings(pkg, MAX_BELOW_GAP);
      expect(w?.message).toContain("1h");
   });
});

describe("a package-scope compile checks the manifest it plans with", () => {
   it("reads publisher.json as edited since the load, not the served package's", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="2h"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { scope: "version", schedule: "0 0 * * *" },
      );
      // Served daily: a 24h gap over a 2h max.
      expect(warnings(pkg, MAX_BELOW_GAP)).toHaveLength(1);
      const { env, name } = loaded!;
      const gapFindings = async () =>
         (
            await env.compileSource(
               name,
               "model.malloy",
               undefined,
               false,
               undefined,
               "package",
            )
         ).problems.filter((p) => p.code === MAX_BELOW_GAP);
      // The compile runs the check: daily in the file too.
      expect(await gapFindings()).toHaveLength(1);
      const manifest = path.join(envPath, name, "publisher.json");
      const json = JSON.parse(await fs.readFile(manifest, "utf8"));
      json.materialization.schedule = "0 * * * *";
      await fs.writeFile(manifest, JSON.stringify(json));
      // Hourly in the file: no gap over 2h, so the compile says nothing.
      expect(await gapFindings()).toEqual([]);
   });
});

describe("a package-scope compile runs the #(index) checks the load runs", () => {
   it("reports an index's fallback and refresh, as the load does", async () => {
      const pkg = await load(`${HEAD}
#(materialize)
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
source: plain is ${ROWS} extend {
  #(index) freshness.fallback="live" refresh="full"
  dimension: cat is category
}
`);
      expect(warnings(pkg, FALLBACK_NOT_ALLOWED)).toHaveLength(1);
      const { env, name } = loaded!;
      const problems = (
         await env.compileSource(
            name,
            "model.malloy",
            undefined,
            false,
            undefined,
            "package",
         )
      ).problems;
      expect(
         problems.filter((p) => p.code === FALLBACK_NOT_ALLOWED),
      ).toHaveLength(1);
      expect(
         problems.filter(
            (p) =>
               p.code === FRESHNESS_KEY_UNKNOWN &&
               p.message.includes('refresh="full"'),
         ),
      ).toHaveLength(1);
   });
});

describe("the checks are cheap on every package read", () => {
   it("answers a package's findings once per plan generation", async () => {
      const pkg = await load(
         `${HEAD}
#(materialize) freshness.max="1d"
source: daily is ${ROWS} -> { group_by: category; aggregate: total is amount.sum() }
`,
         { scope: "version", schedule: "0 0 * * 0" },
      );
      const mz = (
         pkg as unknown as { mz: { freshnessCheckFindings(): unknown } }
      ).mz;
      const first = mz.freshnessCheckFindings();
      pkg.getPackageMetadata();
      expect(mz.freshnessCheckFindings()).toBe(first);
   });

   it("reads a schedule's gaps once per schedule and bound", () => {
      const scan = spyOn(CronEvaluator.prototype, "longestGapSeconds");
      try {
         const schedule = "7 3 * * 1";
         const once = scheduleGapSeconds(schedule, 3600);
         expect(scheduleGapSeconds(schedule, 3600)).toBe(once);
         expect(scan).toHaveBeenCalledTimes(1);
      } finally {
         scan.mockRestore();
      }
   });
});
