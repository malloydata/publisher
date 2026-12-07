// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ preaggregate` planned the same however its line is read. Every
 * `#@ preaggregate` case (the hammer `preaggregation` scenarios, and the
 * spellings v1's reader accepted, one case each) is planned, and each rollup
 * it plans is pinned against a golden. The goldens were recorded under v1's
 * reader and regenerated twice. Once when the line became `#(rollup)`'s
 * synonym (preaggregate_synonym.ts): every rollup, address, table and
 * freshness of a package that loads kept, every load outcome and code kept,
 * and only messages, warning counts and the subjects `#(rollup)` names its
 * refusals by changed. And once when the four rules v1 applied to the
 * `#@ preaggregate` spelling alone were dropped, so the line is judged by
 * `#(rollup)`'s rules only: a grain through a join, conflicting destinations
 * or containers at one grain, and a `storage=` with a quote or backslash now
 * load, and a source with a fan-out join has its rollups planned. The last
 * block pins each of those shapes against the `#(rollup)` line it reads as. Each golden pins its source, base, grain, measures and placement,
 * its content address and
 * compiler key under a fixed connection digest, the table a self-instructed
 * run with no prior entry names it, every rollup refusal, the load's refusal
 * text, and every plan finding by code, subject, tier and message. The
 * deprecation warning (`deprecated-preaggregate-annotation`) is the
 * package's lint, not the plan's, and its text is expected to change when
 * the line is read as a synonym of `#(rollup)` (plan-diff class E9), so no
 * message of that code is pinned.
 *
 * Regenerate the goldens with `UPDATE_GOLDENS=1`; a regenerated golden that
 * differs is a moved rollup, not a characterization to accept.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   addressesOf,
   planCorpusModel,
} from "../../../test_helpers/corpus_plan";
import {
   closeCorpus,
   type CorpusModel,
   HAMMER_URL,
   hammerModels,
   releasingEach,
} from "../../../test_helpers/persist_corpus";
import { installSettings } from "../../../test_helpers/settings_env";
import { deriveSelfInstructions } from "../run/run_instructions";
import { derivePackagePlan, type FinishedBuildPlan } from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";

const GOLDENS = path.resolve(
   import.meta.dir,
   "../../../../tests/goldens/materialization/preaggregate_synonym",
);
const UPDATING = process.env.UPDATE_GOLDENS === "1";

/** The code whose message is expected to change; its subject is pinned. */
const DEPRECATION = "deprecated-preaggregate-annotation";

const declares = (text: string): boolean =>
   /^\s*#@\s*-?preaggregate\b/m.test(text);

/** One planned rollup, as the golden records it. */
interface PinnedRollup {
   sourceID: string;
   name: string;
   base: string;
   grain: string[];
   measures: string[];
   namespace?: string;
   prefix?: string;
   freshness?: unknown;
   address?: string;
   key?: string;
   unkeyable?: string;
   table?: string;
}

interface Pinned {
   rollups: PinnedRollup[];
   refused: string[];
   /** The load's refusal text, one line per malformed finding; empty when it loads. */
   gate: string[];
   findings: {
      code: string;
      subject?: string;
      tier: string;
      message?: string;
   }[];
}

const connections: DuckDBConnection[] = [];
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "preagg-parity-"));
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   await closeCorpus();
   fs.rmSync(scratch, { recursive: true, force: true });
});

const ORDERS = [
   "CREATE TABLE orders (order_id INTEGER, category VARCHAR, region VARCHAR, amount DOUBLE, customer_id INTEGER, secret VARCHAR, order_time TIMESTAMP, order_date DATE)",
   "INSERT INTO orders VALUES (1, 'books', 'US', 100, 1, 'a', TIMESTAMP '2024-01-01 10:00:00', DATE '2024-01-01'), (2, 'books', 'EU', 50, 2, 'b', TIMESTAMP '2024-01-02 11:00:00', DATE '2024-01-02'), (3, 'tools', 'US', 200, 1, 'c', TIMESTAMP '2024-01-03 12:00:00', DATE '2024-01-03')",
   "CREATE TABLE customers (customer_id INTEGER, segment VARCHAR)",
   "INSERT INTO customers VALUES (1, 'retail'), (2, 'pro')",
];

const HEAD =
   "##! experimental { persistence composite_sources access_modifiers }\n";
const BASE =
   "source: orders_raw is duckdb.table('orders')\n" +
   "source: customers_t is duckdb.table('customers') extend { primary_key: customer_id }\n";

/** The spellings v1's reader accepts, and its refusals, one case each. */
const SPELLINGS: [label: string, text: string][] = [
   [
      "one grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
}`,
   ],
   [
      "a comma-separated grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain=["category", "region"]
    total is amount.sum()
}`,
   ],
   [
      "two grains on one measure",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    #@ preaggregate grain="region"
    total is amount.sum()
}`,
   ],
   [
      "a clearing line",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    #@ -preaggregate
    #@ preaggregate grain="region"
    total is amount.sum()
}`,
   ],
   [
      "two measures on one grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
    #@ preaggregate grain="category"
    order_count is count()
}`,
   ],
   [
      "beside a #(rollup) of the same grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
    #(rollup) grain=["category"]
    order_count is count()
}`,
   ],
   [
      "name= placement",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" name="analytics.anything"
    total is amount.sum()
}`,
   ],
   [
      "namespace= placement",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" namespace="analytics"
    total is amount.sum()
}`,
   ],
   [
      "storage= placement",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" storage="lake"
    total is amount.sum()
}`,
   ],
   [
      "a base persisted under a name= container",
      `#@ persist name="warehouse.orders_q"
source: orders is orders_raw -> { select: * } extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
}`,
   ],
   [
      "an average and a distinct count",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    avg_amount is amount.avg()
    #@ preaggregate grain="category"
    customers is count(customer_id)
}`,
   ],
   [
      "an unknown grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="nowhere"
    total is amount.sum()
}`,
   ],
   [
      "an unknown key",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" colour="red"
    total is amount.sum()
}`,
   ],
   [
      "no grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate
    total is amount.sum()
}`,
   ],
   [
      "a grain naming a private dimension",
      `source: orders is orders_raw extend {
  private dimension: hidden_region is region
  measure:
    #@ preaggregate grain="hidden_region"
    total is amount.sum()
}`,
   ],
   [
      "a measure over a join not in the grain",
      `source: customers is duckdb.table('customers') extend { primary_key: customer_id }
source: orders is orders_raw extend {
  join_one: customers with customer_id
  measure:
    #@ preaggregate grain="category"
    joined_total is customers.customer_id.sum()
}`,
   ],
   [
      "a grain through a join",
      `source: customers is duckdb.table('customers') extend { primary_key: customer_id }
source: orders is orders_raw extend {
  join_one: customers with customer_id
  measure:
    #@ preaggregate grain="customers.segment"
    total is amount.sum()
}`,
   ],
   [
      "a freshness window",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" freshness.window="24h"
    total is amount.sum()
}`,
   ],
   [
      "a freshness window and fallback",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" freshness.window="24h" freshness.fallback="live"
    total is amount.sum()
}`,
   ],
   [
      "an empty grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain=""
    total is amount.sum()
}`,
   ],
   [
      "a grain naming a measure",
      `source: orders is orders_raw extend {
  measure: n is count()
  measure:
    #@ preaggregate grain="n"
    total is amount.sum()
}`,
   ],
   [
      "a grain naming a view",
      `source: orders is orders_raw extend {
  view: by_cat is { group_by: category }
  measure:
    #@ preaggregate grain="by_cat"
    total is amount.sum()
}`,
   ],
   [
      "a grain naming a declared truncation",
      `source: orders is orders_raw extend {
  dimension: order_day is order_time.day
  measure:
    #@ preaggregate grain="order_day"
    total is amount.sum()
}`,
   ],
   [
      "an inline truncation grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="order_time.day"
    total is amount.sum()
}`,
   ],
   [
      "a truncation of a non-temporal field",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category.day"
    total is amount.sum()
}`,
   ],
   [
      "a raw column grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="order_id"
    total is amount.sum()
}`,
   ],
   [
      "on a dimension",
      `source: orders is orders_raw extend {
  dimension:
    #@ preaggregate grain="category"
    cat is category
  measure: total is amount.sum()
}`,
   ],
   [
      "on a view",
      `source: orders is orders_raw extend {
  measure: total is amount.sum()
  #@ preaggregate grain="category"
  view: by_cat is { group_by: category }
}`,
   ],
   [
      "on a join",
      `source: orders is orders_raw extend {
  measure: total is amount.sum()
  #@ preaggregate grain="category"
  join_one: c is customers_t with customer_id
}`,
   ],
   [
      "a negated measure",
      `source: orders is orders_raw extend {
  measure:
    #@ -preaggregate
    total is amount.sum()
}`,
   ],
   [
      "a join_many",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
  join_many: c is customers_t on customer_id = c.customer_id
}`,
   ],
   [
      "a join_cross",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
  join_cross: c is customers_t
}`,
   ],
   [
      "a fan-out join beside a join_one",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
  join_one: safe is customers_t with customer_id
  join_many: risky is customers_t on customer_id = risky.customer_id
}`,
   ],
   [
      "conflicting namespaces at one grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" namespace="ns_a"
    total is amount.sum()
    #@ preaggregate grain="category" namespace="ns_b"
    n is count()
}`,
   ],
   [
      "conflicting destinations at one grain",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" storage="lake"
    total is amount.sum()
    #@ preaggregate grain="category" storage="other"
    n is count()
}`,
   ],
   [
      "namespace= with storage=",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" namespace="ns_a" storage="lake"
    total is amount.sum()
}`,
   ],
   [
      "a storage= with a backslash",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" storage="la\\\\ke"
    total is amount.sum()
}`,
   ],
   [
      "a storage= with a quote",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" storage="la\\"ke"
    total is amount.sum()
}`,
   ],
   [
      "on a source",
      `#@ preaggregate grain="category"
source: orders is orders_raw extend {
  measure: total is amount.sum()
}`,
   ],
   [
      "a base persisted with storage=",
      `#@ persist storage="lake"
source: orders is orders_raw -> { select: * } extend {
  measure:
    #@ preaggregate grain="category" namespace="ns_a"
    total is amount.sum()
}`,
   ],
   [
      "a private measure",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
} include {
  public: category, amount, order_id
  private: total
}`,
   ],
   [
      "an extension inheriting a measure",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
}
source: orders2 is orders extend { dimension: big is amount > 100 }`,
   ],
];

/**
 * The shapes v1 judged by rules of the `#@ preaggregate` spelling alone, which
 * the synonym no longer applies: each must plan as its `#(rollup)` line.
 */
const SAME_AS_ROLLUP = [
   "a grain through a join",
   "conflicting destinations at one grain",
   "conflicting namespaces at one grain",
   "a storage= with a quote",
   "a storage= with a backslash",
   "a join_many",
   "a join_cross",
   "a fan-out join beside a join_one",
];

/** Keys the synonym hands to `#(rollup)`'s reader to judge, not drops. */
const SAME_AS_ROLLUP_EXTRA: [label: string, text: string][] = [
   [
      "a freshness value on the key itself",
      `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category" freshness=1h
    total is amount.sum()
}`,
   ],
   [
      "a key before the directive",
      `source: orders is orders_raw extend {
  measure:
    #@ persist preaggregate grain="category"
    total is amount.sum()
}`,
   ],
];

/**
 * `text` with each `#@ preaggregate` line written as the `#(rollup)` line it
 * means: a comma-separated `grain=` as a list, every other key as written.
 */
function rollupSpelling(text: string): string {
   return text.replace(/^(\s*)#@ (.*)$/gm, (line, indent: string, rest) => {
      if (!/(^|\s)preaggregate\b/.test(rest)) return line;
      const keys = rest
         .replace(/(^|\s)preaggregate\b/, "")
         .replace(
            /grain="([^"]*)"/,
            (_: string, g: string) =>
               `grain=[${g
                  .split(",")
                  .map((d) => JSON.stringify(d.trim()))
                  .join(", ")}]`,
         )
         .trim();
      return `${indent}#(rollup) ${keys}`;
   });
}

const slug = (label: string) =>
   label
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "");

/**
 * One case's package: `files` by name, each under the case's flags, the
 * first file holding the base sources; planned from `entry`.
 */
async function spellingModel(
   label: string,
   files: Readonly<Record<string, string>>,
   entry: string,
): Promise<CorpusModel> {
   const dir = path.join(scratch, slug(label));
   fs.mkdirSync(dir, { recursive: true });
   const duckdb = new DuckDBConnection(
      "duckdb",
      path.join(dir, "duckdb.db"),
      dir,
   );
   connections.push(duckdb);
   for (const sql of ORDERS) await duckdb.runSQL(sql);
   const names = Object.keys(files);
   return {
      label: `spelling/${slug(label)}`,
      files: new Map(
         names.map((name, k) => [
            `${HAMMER_URL}pa/${name}`,
            `${HEAD}${k === 0 ? BASE : ""}${files[name]}\n`,
         ]),
      ),
      entry: `${HAMMER_URL}pa/${entry}`,
      connections: new Map([["duckdb", duckdb]]),
   };
}

/**
 * Cases of more than one file: each file is planned as its own model, and
 * the golden pins each model's plan by its file.
 */
const MULTI_FILE: [label: string, files: Record<string, string>][] = [
   [
      "a measure declared in an imported file",
      {
         "base.malloy": `source: orders is orders_raw extend {
  measure:
    #@ preaggregate grain="category"
    total is amount.sum()
}`,
         "m.malloy": `import "base.malloy"
source: orders_more is orders extend { dimension: big is amount > 100 }`,
      },
   ],
];

/** What one model's plan pins, its sourceIDs relative to `root`. */
function pinned(compiled: FinishedBuildPlan, root: string): Pinned {
   // Each root as `pathToFileURL` spells it, the form a sourceID's URL takes
   // on every platform (`file:///D:/…` on Windows, not `file://D:\…`).
   const roots = [root, fs.realpathSync(root), fs.realpathSync.native(root)]
      .flatMap((r) => [`file://${r}`, pathToFileURL(r).href])
      .map((r) => r.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
   const label = (text: string) =>
      text.replace(new RegExp(`(?:${roots.join("|")})`, "g"), "<root>");
   const addressing = new Map(
      addressesOf(compiled).map((a) => [a.sourceID, a]),
   );
   const fixedOf = new Map(
      [...addressing.values()]
         .filter((a) => a.realAddress && a.address)
         .map((a) => [a.realAddress as string, a.address as string]),
   );
   const tables = new Map<string, string>();
   try {
      const packagePath = path.join(root, "pa");
      const { instructions } = deriveSelfInstructions(
         compiled,
         undefined,
         {},
         undefined,
         { environmentName: "env", packageName: "pa", packagePath },
      );
      for (const i of instructions) {
         tables.set(
            fixedOf.get(i.sourceEntityId) ?? i.sourceEntityId,
            i.physicalTableName,
         );
      }
   } catch (error) {
      tables.set("<refused>", String((error as Error).message));
   }
   const rollups: PinnedRollup[] = [];
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      if (table.kind !== "rollup") continue;
      const plan = table.rollup;
      const a = addressing.get(sourceID);
      rollups.push({
         sourceID: label(sourceID),
         name: table.source.name,
         base: plan.baseSourceName,
         grain: [...plan.grainDimensions],
         measures: plan.measures.map((m) => m.name).sort(),
         ...(plan.namespace !== undefined ? { namespace: plan.namespace } : {}),
         ...(plan.prefix !== undefined ? { prefix: plan.prefix } : {}),
         ...(plan.freshness !== undefined ? { freshness: plan.freshness } : {}),
         ...(a?.address ? { address: a.address } : {}),
         ...(a?.key ? { key: a.key } : {}),
         ...(a?.unkeyable ? { unkeyable: label(a.unkeyable) } : {}),
         ...(a?.address && tables.has(a.address)
            ? { table: tables.get(a.address) }
            : {}),
      });
   }
   rollups.sort((x, y) => x.sourceID.localeCompare(y.sourceID));
   // A base's `#@ persist name=` warns `deprecated-persist-keys` for this
   // release; the rollups v1's reader planned are what is compared here.
   const findings = (compiled.annotationFindings ?? [])
      .filter((f) => f.code !== "deprecated-persist-keys")
      .map((f) => ({
         code: f.code,
         ...(f.subject !== undefined ? { subject: f.subject } : {}),
         tier: f.outcome,
         ...(f.code === DEPRECATION ? {} : { message: label(f.message) }),
      }))
      .sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
   const refused = (compiled.annotationFindings ?? [])
      .filter((f) => f.refused !== undefined)
      .map((f) => `${f.subject ?? ""}: ${f.refused?.reason}`)
      .sort();
   const gate = runLoadGateText(derivePackagePlan(compiled, null), {
      versionScoped: false,
   })
      .split("\n")
      .filter((line) => line.length > 0)
      .map(label)
      .sort();
   return { rollups, refused, gate, findings };
}

/** Each golden a case wrote or compared, relative to {@link GOLDENS}. */
const claimed = new Set<string>();

function expectPinned(stem: string, actual: unknown): void {
   const file = path.join(GOLDENS, `${stem}.json`);
   claimed.add(path.relative(GOLDENS, file));
   const text = `${JSON.stringify(actual, null, 2)}\n`;
   if (UPDATING) {
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, text);
      return;
   }
   expect(
      fs.existsSync(file),
      `${file} (regenerate with UPDATE_GOLDENS=1)`,
   ).toBe(true);
   expect(actual).toEqual(JSON.parse(fs.readFileSync(file, "utf8")) as unknown);
}

describe("#@ preaggregate parity: every case plans the rollups v1's reader planned", () => {
   // Installed once for the block and restored after it, so no setting
   // outlives this file.
   let restore: (() => void) | undefined;
   beforeAll(() => {
      restore = installSettings({
         env: {},
      }).restore;
   });
   afterAll(() => restore?.());

   for (const [label, text] of SPELLINGS) {
      it(`${label}`, async () => {
         const root = fs.mkdtempSync(path.join(scratch, "plan-"));
         const compiled = await planCorpusModel(
            await spellingModel(label, { "m.malloy": text }, "m.malloy"),
            root,
         );
         expectPinned(`spelling/${slug(label)}`, pinned(compiled, root));
      });
   }

   for (const [label, files] of MULTI_FILE) {
      it(`${label}`, async () => {
         const byFile: Record<string, Pinned> = {};
         for (const entry of Object.keys(files)) {
            const root = fs.mkdtempSync(path.join(scratch, "plan-"));
            // Each file as its own model, as the baseline was recorded.
            const compiled = await planCorpusModel(
               await spellingModel(`${label}-${entry}`, files, entry),
               root,
               undefined,
               { entryOnly: true },
            );
            byFile[entry] = pinned(compiled, root);
         }
         expectPinned(`spelling/${slug(label)}`, byFile);
      });
   }

   it(
      "the hammer preaggregation scenarios",
      async () => {
         const { models } = await hammerModels(declares);
         // The corpus must be real, or the check passes vacuously: every
         // preaggregation scenario, counted by scenario, not by model.
         const scenarios = new Set(models.map((m) => m.label.split("/")[1]));
         expect(scenarios.size).toBeGreaterThanOrEqual(4);
         for await (const model of releasingEach(models)) {
            const root = fs.mkdtempSync(path.join(scratch, "plan-"));
            const [, scenario, ...rest] = model.label.split("/");
            const stem = `hammer/${scenario}__${rest.join("__").replace(/\.malloy$/, "")}`;
            expectPinned(
               stem,
               pinned(await planCorpusModel(model, root), root),
            );
         }
      },
      { timeout: 300000 },
   );

   it("a #@ preaggregate line plans, refuses and loads as the #(rollup) line it reads as", async () => {
      const rows: [label: string, text: string][] = [
         ...SAME_AS_ROLLUP.map(
            (label) =>
               SPELLINGS.find(([l]) => l === label) ??
               (() => {
                  throw new Error(`no spelling "${label}"`);
               })(),
         ),
         ...SAME_AS_ROLLUP_EXTRA,
      ];
      for (const [label, text] of rows) {
         const planOf = async (body: string, tag: string) => {
            const root = fs.mkdtempSync(path.join(scratch, "plan-"));
            const out = pinned(
               await planCorpusModel(
                  await spellingModel(
                     `same-${tag}-${label}`,
                     { "m.malloy": body },
                     "m.malloy",
                  ),
                  root,
               ),
               root,
            );
            return {
               ...out,
               findings: out.findings.filter((f) => f.code !== DEPRECATION),
            };
         };
         const rollup = rollupSpelling(text);
         expect(rollup, label).not.toContain("#@ preaggregate");
         const synonym = await planOf(text, "synonym");
         expect(synonym, label).toEqual(await planOf(rollup, "rollup"));
      }
   });

   // Last: a golden no case wrote or compared is a case that went away
   // unnoticed. An update run removes it.
   it("leaves no golden that no case produces", () => {
      const all = fs
         .readdirSync(GOLDENS, { recursive: true, encoding: "utf8" })
         .filter((f) => f.endsWith(".json"))
         .map((f) => f.split(path.sep).join("/"));
      const orphans = all.filter(
         (f) => !claimed.has(f.split("/").join(path.sep)),
      );
      if (UPDATING) {
         for (const f of orphans) fs.rmSync(path.join(GOLDENS, f));
         return;
      }
      expect(orphans).toEqual([]);
   });
});
