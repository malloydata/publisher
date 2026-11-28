// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ preaggregate` planned the same however its line is read. Every
 * `#@ preaggregate` case (the hammer `preaggregation` scenarios, and the
 * spellings v1's reader accepts, one case each) is planned, and each rollup
 * it plans is pinned against a golden recorded under v1's reader: its
 * source, base, grain, measures and placement, its content address and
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
   storage?: string;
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
   "CREATE TABLE orders (order_id INTEGER, category VARCHAR, region VARCHAR, amount DOUBLE, customer_id INTEGER, secret VARCHAR)",
   "INSERT INTO orders VALUES (1, 'books', 'US', 100, 1, 'a'), (2, 'books', 'EU', 50, 2, 'b'), (3, 'tools', 'US', 200, 1, 'c')",
   "CREATE TABLE customers (customer_id INTEGER, segment VARCHAR)",
   "INSERT INTO customers VALUES (1, 'retail'), (2, 'pro')",
];

const HEAD = "##! experimental { persistence composite_sources }\n";
const BASE = "source: orders_raw is duckdb.table('orders')\n";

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
    #@ preaggregate grain="category, region"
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
      "a hidden grain field",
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
];

const slug = (label: string) =>
   label
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .replace(/^-|-$/g, "");

async function spellingModel(
   label: string,
   text: string,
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
   const entry = `${HAMMER_URL}pa/m.malloy`;
   return {
      label: `spelling/${slug(label)}`,
      files: new Map([[entry, `${HEAD}${BASE}${text}\n`]]),
      entry,
      connections: new Map([["duckdb", duckdb]]),
   };
}

/** What one model's plan pins, its sourceIDs relative to `root`. */
function pinned(compiled: FinishedBuildPlan, root: string): Pinned {
   const roots = [root, fs.realpathSync(root)].map((r) =>
      r.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"),
   );
   const label = (text: string) =>
      text.replace(new RegExp(`file://(?:${roots.join("|")})`, "g"), "<root>");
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
         ...(plan.storage !== undefined ? { storage: plan.storage } : {}),
         ...(a?.address ? { address: a.address } : {}),
         ...(a?.key ? { key: a.key } : {}),
         ...(a?.unkeyable ? { unkeyable: label(a.unkeyable) } : {}),
         ...(a?.address && tables.has(a.address)
            ? { table: tables.get(a.address) }
            : {}),
      });
   }
   rollups.sort((x, y) => x.sourceID.localeCompare(y.sourceID));
   const findings = (compiled.annotationFindings ?? [])
      .map((f) => ({
         code: f.code,
         ...(f.subject !== undefined ? { subject: f.subject } : {}),
         tier: f.tier,
         ...(f.code === DEPRECATION ? {} : { message: label(f.message) }),
      }))
      .sort((x, y) => JSON.stringify(x).localeCompare(JSON.stringify(y)));
   const refused = (compiled.annotationFindings ?? [])
      .filter((f) => f.refused !== undefined)
      .map((f) => `${f.subject ?? ""}: ${f.refused?.reason}`)
      .sort();
   const gate = runLoadGateText(derivePackagePlan(compiled, null), {
      enforceCollisions: true,
      versionScoped: false,
   })
      .split("\n")
      .filter((line) => line.length > 0)
      .map(label)
      .sort();
   return { rollups, refused, gate, findings };
}

function expectPinned(stem: string, actual: Pinned): void {
   const file = path.join(GOLDENS, `${stem}.json`);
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
   expect(actual).toEqual(JSON.parse(fs.readFileSync(file, "utf8")) as Pinned);
}

describe("#@ preaggregate parity: every case plans the rollups v1's reader planned", () => {
   // Installed once for the block and restored after it, so no setting
   // outlives this file.
   let restore: (() => void) | undefined;
   beforeAll(() => {
      restore = installSettings({
         env: { PUBLISHER_MATERIALIZE: "true", PERSIST_STORAGE_MODE: "on" },
      }).restore;
   });
   afterAll(() => restore?.());

   for (const [label, text] of SPELLINGS) {
      it(`${label}`, async () => {
         const root = fs.mkdtempSync(path.join(scratch, "plan-"));
         const compiled = await planCorpusModel(
            await spellingModel(label, text),
            root,
         );
         expectPinned(`spelling/${slug(label)}`, pinned(compiled, root));
      });
   }

   it(
      "the hammer preaggregation scenarios",
      async () => {
         const { models } = await hammerModels(declares);
         // The corpus must be real, or the check passes vacuously.
         expect(models.length).toBeGreaterThanOrEqual(7);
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
});
