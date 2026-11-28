// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Chained-build parity for `#@ persist`: every `persist` source over the
 * hammer corpus whose build reads another planned source (a chain: hammer
 * 11, 54, 71 to 74, 85, 91, 95, 96, 101, 106, 107 and 114 among them) keeps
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
   hammerModels,
   materializes,
   releasingEach,
} from "../../../test_helpers/persist_corpus";
import { useMaterializationOn } from "../../../test_helpers/settings_env";

const GOLDENS = path.resolve(
   import.meta.dir,
   "../../../../tests/goldens/materialization/corpus",
);

/**
 * The scenarios the design names as the corpus's chained persist cases
 * whose chain is in the plan. Two more it names, 73 and 91, chain only at
 * run time (one planned source, or two with no build edge between them), so
 * only a real build shows their chain.
 */
const NAMED_CHAINS = [11, 54, 71, 72, 74, 85, 95, 96, 101, 106, 107, 114];

/** One chained source as a golden records it. */
interface RecordedChain {
   reads: string[];
   chainedSQL: string;
}

function stemOf(model: CorpusModel): string {
   const [, scenario, ...rest] = model.label.split("/");
   return path.join(
      "hammer",
      scenario,
      rest.join("__").replace(/\.malloy$/, ""),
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

/** How many chained persist sources the goldens record today. */
const RECORDED_CHAINS = 43;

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
         const stem = path.join(
            "hammer",
            scenario,
            file.replace(/\.build\.sql$/, ""),
         );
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
useMaterializationOn();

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
               for (const a of addressesOf(compiled)) {
                  if (compiled.tables[a.sourceID]?.kind !== "persist") continue;
                  if (a.reads.length === 0) continue;
                  const id = norm(a.sourceID);
                  const want = recorded.get(id);
                  if (!want) {
                     moved.push(
                        `${stem} ${id}: a chain the goldens do not record`,
                     );
                     continue;
                  }
                  compared++;
                  matched.add(`${stem} ${id}`);
                  scenarios.add(Number(stem.split(path.sep)[1].split("-")[0]));
                  const reads = a.reads.map(norm);
                  if (JSON.stringify(reads) !== JSON.stringify(want.reads)) {
                     moved.push(
                        `${stem} ${id}: reads ${want.reads.join(", ")} -> ${reads.join(", ")}`,
                     );
                  }
                  const chained = norm(a.chainedBuildSQL ?? a.buildSQL ?? "");
                  if (chained !== want.chainedSQL) {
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
            if (!matched.has(key)) moved.push(`${key}: no longer a chain`);
         }
         // The corpus's chains must be found, or the check passes vacuously.
         expect(compared).toBe(RECORDED_CHAINS);
         expect(substituted).toBeGreaterThan(10);
         expect(
            NAMED_CHAINS.filter((n) => !scenarios.has(n)),
            "named chained scenarios with no chained persist source found",
         ).toEqual([]);
         expect(moved).toEqual([]);
      },
      { timeout: 300000 },
   );
});
