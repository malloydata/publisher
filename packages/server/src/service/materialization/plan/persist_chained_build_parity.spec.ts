// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Chained-build parity for `#@ persist`: every `persist` source over the
 * hammer corpus whose build reads another planned source (a chain) keeps
 * the build edges and the chained build SQL the materialization goldens
 * recorded. The chained SQL is the build SQL with every other planned source
 * already built, which shows the build reading its persisted upstream's
 * table (`built.<upstream>`) rather than recomputing it.
 *
 * This pins the plan side of a chain. The other side, that a chained build
 * run under two releases names the same upstream tables in `builtFrom` and
 * writes the same rows, needs real builds on DuckDB and Postgres, which the
 * hammer suite and the conformance runner's served-against-live check run.
 */

import { afterAll, describe, expect, it } from "bun:test";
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
   materializes,
   releasingEach,
} from "../../../test_helpers/persist_corpus";

const GOLDENS = path.resolve(
   import.meta.dir,
   "../../../../tests/persist_v1_baseline",
);

/**
 * The scenarios the design names as the corpus's chained persist cases
 * whose chain is in the plan. 91 chains only at run time (two planned
 * sources with no build edge between them), so only a real build shows its
 * chain.
 */
const NAMED_CHAINS = [11, 15, 85, 95, 96, 99, 100, 101, 107, 114];

/**
 * What moved because a hammer model no longer declares `storage=`: a
 * database build reads every stored source its intermediate joins, and a
 * scenario of the storage tier alone is gone, its chains with it. Pinned, so a change in
 * what moves is seen.
 */
const CONVERTED_FROM_STORAGE = [
   "hammer/108-a-parents-view-over-an-unbindable-join-keeps-its-dimensions/pvd__pvd rollup@<hammer>/pvd/pvd.malloy: no longer a chain",
   "hammer/54-chained-build-error-redaction/cbe__cbe rollup@<hammer>/cbe/cbe.malloy: no longer a chain",
   "hammer/106-a-parents-join-to-a-warehouse-table-does-not-stop-the-chain/pjw__pjw rollup@<hammer>/pjw/pjw.malloy: no longer a chain",
   "hammer/33-cross-worker-reference-isolation/xw__xw rollup@<hammer>/xw/xw.malloy: no longer a chain",
   "hammer/93-a-join-declared-on-a-stored-upstream-counts-as-reaching-what-it-joins/sjs__sjs daily@<hammer>/sjs/sjs.malloy: no longer a chain",
   "hammer/93-a-join-declared-on-a-stored-upstream-counts-as-reaching-what-it-joins/sjs__sjs rollup@<hammer>/sjs/sjs.malloy: no longer a chain",
   "hammer/90-an-intermediate-joining-two-stored-sources-is-still-built-from-them/ctp__ctp rollup@<hammer>/ctp/ctp.malloy: reads daily@<hammer>/ctp/ctp.malloy -> daily@<hammer>/ctp/ctp.malloy, daily_counts@<hammer>/ctp/ctp.malloy",
   "hammer/94-a-downstream-stacks-when-its-address-folds-in-the-destination/ppu__ppu rollup@<hammer>/ppu/ppu.malloy: no longer a chain",
];

/** One chained source as a golden records it. */
interface RecordedChain {
   reads: string[];
   chainedSQL: string;
}

/** Each source's recorded address, by sourceID, from a `.build.sql`. */
function recordedAddresses(stem: string): Map<string, string> {
   const file = path.join(GOLDENS, `${stem}.build.sql`);
   const out = new Map<string, string>();
   if (!fs.existsSync(file)) return out;
   let current: string | undefined;
   for (const line of fs.readFileSync(file, "utf8").split("\n")) {
      const id = /^-- sourceID: (.+)$/.exec(line)?.[1];
      if (id) current = id;
      const address = /^-- sourceEntityId: ([0-9a-f]+)$/.exec(line)?.[1];
      if (address && current) out.set(current, address);
   }
   return out;
}

/**
 * The golden stem of a corpus model: `/`-separated on every platform.
 */
function stemOf(model: CorpusModel): string {
   const [, scenario, ...rest] = model.label.split("/");
   return ["hammer", scenario, rest.join("__").replace(/\.malloy$/, "")].join(
      "/",
   );
}

/**
 * Each source's `reads:` and its chained build SQL (the build SQL itself
 * when the golden records no separate chained text), from a `.build.sql`.
 */
function recordedChains(stem: string): Map<string, RecordedChain> {
   const file = path.join(GOLDENS, `${stem}.build.sql`);
   const out = new Map<string, RecordedChain>();
   if (!fs.existsSync(file)) return out;
   const blocks = fs
      .readFileSync(file, "utf8")
      .split(/^-- ==== source .*$/m)
      .slice(1);
   for (const block of blocks) {
      const sourceID = /^-- sourceID: (.+)$/m.exec(block)?.[1];
      if (!sourceID) continue;
      const reads = /^-- reads: (.+)$/m.exec(block)?.[1]?.split(", ") ?? [];
      // A block ends where the generated files start.
      const body = block.split(/^-- generated files$/m)[0];
      const chained = body.split(
         /^-- build SQL with every other planned source built:$/m,
      )[1];
      const build = body.split(/^-- build SQL:$/m)[1]?.split(/^-- /m)[0];
      out.set(sourceID, {
         reads,
         chainedSQL: (chained ?? build ?? "").trim(),
      });
   }
   return out;
}

/** How many chained persist sources the goldens record that this planner plans. */
const RECORDED_CHAINS = 33;

/**
 * Every chained `persist` source the goldens record, as `<stem> <sourceID>`:
 * a `.build.sql` block with a `reads:` line whose source the `.plan.json`
 * says is of kind `persist`.
 */
function recordedPersistChains(): Map<string, RecordedChain> {
   const out = new Map<string, RecordedChain>();
   const hammer = path.join(GOLDENS, "hammer");
   for (const scenario of fs.readdirSync(hammer)) {
      for (const file of fs.readdirSync(path.join(hammer, scenario))) {
         if (!file.endsWith(".build.sql")) continue;
         const stem = [
            "hammer",
            scenario,
            file.replace(/\.build\.sql$/, ""),
         ].join("/");
         const planFile = path.join(GOLDENS, `${stem}.plan.json`);
         const kinds =
            (
               JSON.parse(fs.readFileSync(planFile, "utf8")) as {
                  internal?: { kinds?: Record<string, string> };
               }
            ).internal?.kinds ?? {};
         for (const [id, chain] of recordedChains(stem)) {
            if (chain.reads.length > 0 && kinds[id] === "persist") {
               out.set(`${stem} ${id}`, chain);
            }
         }
      }
   }
   return out;
}

afterAll(closeCorpus);

describe("#@ persist chained-build parity over the hammer corpus", () => {
   it(
      "keeps every chained persist source's edges and chained build SQL",
      async () => {
         const root = fs.mkdtempSync(path.join(os.tmpdir(), "chain-parity-"));
         const forms = [root, fs.realpathSync(root)].flatMap((r) => [
            pathToFileURL(r).href,
            r,
         ]);
         const norm = (text: string) =>
            forms.reduce((t, f) => t.split(f).join("<hammer>"), text).trim();
         const moved: string[] = [];
         const matched = new Set<string>();
         const scenarios = new Set<number>();
         let compared = 0;
         let substituted = 0;
         try {
            const { models } = await hammerModels(materializes);
            for await (const model of releasingEach(models)) {
               const stem = stemOf(model);
               let compiled: Awaited<ReturnType<typeof planCorpusModel>>;
               try {
                  compiled = await planCorpusModel(model, root);
               } catch {
                  continue;
               }
               const recorded = recordedChains(stem);
               // An extension that only inherits #@ persist leaves the plan
               // (E1): an edge or a table read naming it names the retained
               // source at its address, which is the table it always meant.
               const addresses = recordedAddresses(stem);
               const plannedIDs = new Set(
                  Object.keys(compiled.tables).map((id) => norm(id)),
               );
               const retainedAt = new Map<string, string>();
               for (const [id, address] of addresses) {
                  if (plannedIDs.has(id)) retainedAt.set(address, id);
               }
               const viaE1 = (id: string): string => {
                  if (plannedIDs.has(id)) return id;
                  const address = addresses.get(id);
                  return (address && retainedAt.get(address)) ?? id;
               };
               const nameOf = (id: string) => id.split("@")[0];
               const builtNames = new Map<string, string>();
               for (const id of addresses.keys()) {
                  if (viaE1(id) !== id)
                     builtNames.set(nameOf(id), nameOf(viaE1(id)));
               }
               const sameTables = (sql: string) =>
                  sql.replace(
                     /\bbuilt\.([A-Za-z_][A-Za-z0-9_]*)/g,
                     (whole, name: string) =>
                        builtNames.has(name)
                           ? `built.${builtNames.get(name)}`
                           : whole,
                  );
               const ownPath = model.entry
                  .slice(HAMMER_URL.length)
                  .split("/")
                  .slice(1)
                  .join("/");
               for (const a of addressesOf(compiled)) {
                  if (compiled.tables[a.sourceID]?.kind !== "persist") continue;
                  if (a.reads.length === 0) continue;
                  const id = norm(a.sourceID);
                  const want = recorded.get(id);
                  // The package's plan holds every model's sources; a model's
                  // golden records the ones its own file declares, and those
                  // it imports.
                  if (
                     !want &&
                     compiled.tables[a.sourceID]?.modelPath !== ownPath
                  ) {
                     continue;
                  }
                  if (!want) {
                     moved.push(
                        `${stem} ${id}: a chain the goldens do not record`,
                     );
                     continue;
                  }
                  compared++;
                  matched.add(`${stem} ${id}`);
                  scenarios.add(Number(stem.split("/")[1].split("-")[0]));
                  // Edges as a set: their order means nothing.
                  const reads = [...new Set(a.reads.map(norm))].sort();
                  const wantReads = [
                     ...new Set([...want.reads.map(viaE1)]),
                  ].sort();
                  if (JSON.stringify(reads) !== JSON.stringify(wantReads)) {
                     moved.push(
                        `${stem} ${id}: reads ${wantReads.join(", ")} -> ${reads.join(", ")}`,
                     );
                  }
                  const chained = norm(a.chainedBuildSQL ?? a.buildSQL ?? "");
                  if (sameTables(chained) !== sameTables(want.chainedSQL)) {
                     moved.push(`${stem} ${id}: its chained build SQL moved`);
                  }
                  // A source whose only edge is a join its read applies (not
                  // its build) has nothing to substitute, and is still
                  // compared above.
                  if (/\bbuilt\./.test(chained)) substituted++;
               }
            }
         } finally {
            fs.rmSync(root, { recursive: true, force: true });
         }
         console.log(
            `persist chained-build parity: ${compared} chained sources in ${scenarios.size} scenarios, ${substituted} reading an upstream's table`,
         );
         // The other direction: every chained persist source the goldens
         // record is still planned as a chain.
         for (const [key] of recordedPersistChains()) {
            if (!matched.has(key)) {
               moved.push(`${key}: no longer a chain`);
            }
         }
         // The corpus's chains must be found, or the check passes vacuously.
         expect(compared).toBe(RECORDED_CHAINS);
         expect(substituted).toBe(30);
         expect(
            NAMED_CHAINS.filter((n) => !scenarios.has(n)),
            "named chained scenarios with no chained persist source found",
         ).toEqual([]);
         expect(
            moved.filter((m) => CONVERTED_FROM_STORAGE.includes(m)).sort(),
         ).toEqual([...CONVERTED_FROM_STORAGE].sort());
         expect(
            moved.filter((m) => !CONVERTED_FROM_STORAGE.includes(m)),
         ).toEqual([]);
      },
      { timeout: 300000 },
   );
});
